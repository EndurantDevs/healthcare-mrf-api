// Licensed under the HealthPorta Non-Commercial License (see LICENSE).
//! Phase 2 parallel FHIR and MRF payer TSV ingestion into K binary payer shards.

use std::collections::HashMap;
use std::io;
use std::path::PathBuf;
use std::sync::RwLock;
use std::time::Instant;

use rayon::prelude::*;
use xxhash_rust::xxh3::xxh3_64;

use ptg2_scanner::address_corroboration::{
    is_mailbox_lines, normalize_building_key_and_compat_with_line2, normalize_payer_parent_key,
    street_office_key,
};
use ptg2_scanner::address_corroboration_parallel_io::{
    for_each_tsv_line, plan_tsv_chunks, LocalCompatSigCache, LocalShardBuffers, ShardFilePool,
};
use ptg2_scanner::address_corroboration_v9_suite::CompatSigInterner;

use super::cli_and_cutoffs::Args;
use super::ingest_partition::{
    resolve_aliased_building, IngestCounters, SampleIngestRaw, SamplePayerMap,
    LOCAL_SHARD_FLUSH_BYTES, MIN_PARALLEL_INGEST_CHUNK_BYTES,
};
use super::reference_inputs::{hash_mrf_raw_key, merge_sample_bldg_keys, ReferenceInputs};
use super::shard_records::{
    intern_parent_shared, pg_field_fast, pg_unescape_cow, shard_path, split_tsv_fixed,
    write_payer_rec, ParentInterner, PayerRec,
};

struct FhirChunkAcc {
    total_in: u64,
    accepted: u64,
    mailbox: u64,
    stale: u64,
    skipped: u64,
    sample_fhir: SamplePayerMap,
    sample_bldg: HashMap<u64, String>,
}

struct MrfChunkAcc {
    total_in: u64,
    accepted: u64,
    mailbox: u64,
    skipped: u64,
    sample_mrf: SamplePayerMap,
    sample_bldg: HashMap<u64, String>,
}

struct PayerIngestContext<'a> {
    args: &'a Args,
    refs: &'a ReferenceInputs,
    compat_interner_lock: &'a RwLock<CompatSigInterner>,
    interner_lock: &'a RwLock<ParentInterner>,
    payer_pool: &'a ShardFilePool,
    target_ingest_chunks: usize,
    should_sample: bool,
    t0: Instant,
}

/// Expected FHIR TSV (7 cols):
/// 0:npi, 1:first_line, 2:second_line, 3:postal_code, 4:premise_key, 5:address_key, 6:source_id
fn partition_fhir_rows(
    ctx: &PayerIngestContext<'_>,
    counters: &mut IngestCounters,
    sample_raw: &mut SampleIngestRaw,
) -> io::Result<()> {
    let fhir_chunks = plan_tsv_chunks(
        &ctx.args.fhir,
        ctx.target_ingest_chunks,
        MIN_PARALLEL_INGEST_CHUNK_BYTES,
    )?;

    let fhir_accs: Result<Vec<FhirChunkAcc>, io::Error> = fhir_chunks
        .par_iter()
        .map(|chunk| {
            let mut local_bufs = LocalShardBuffers::new(ctx.args.shards, LOCAL_SHARD_FLUSH_BYTES);
            let mut sig_cache = LocalCompatSigCache::new(ctx.compat_interner_lock);
            let mut fallback_src_cache: HashMap<String, u16> = HashMap::new();
            let mut acc = FhirChunkAcc {
                total_in: 0,
                accepted: 0,
                mailbox: 0,
                stale: 0,
                skipped: 0,
                sample_fhir: HashMap::new(),
                sample_bldg: HashMap::new(),
            };
            for_each_tsv_line(chunk, |line| {
                acc.total_in += 1;
                let (cols, col_count) = split_tsv_fixed::<7>(line);
                if col_count < 7 {
                    acc.skipped += 1;
                    return Ok(());
                }
                let Some(npi) = pg_field_fast(cols[0]).and_then(|s| s.parse::<u64>().ok()) else {
                    acc.skipped += 1;
                    return Ok(());
                };
                let Some(source_id_cow) = pg_unescape_cow(cols[6]) else {
                    acc.skipped += 1;
                    return Ok(());
                };
                let source_id = source_id_cow.as_ref();
                if ctx.refs.dropped_fhir_sources.contains(source_id) {
                    acc.stale += 1;
                    return Ok(());
                }
                let first_line = pg_unescape_cow(cols[1]);
                let second_line = pg_unescape_cow(cols[2]);
                if is_mailbox_lines(first_line.as_deref(), second_line.as_deref()) {
                    acc.mailbox += 1;
                    return Ok(());
                }
                let postal_code = pg_unescape_cow(cols[3]);
                let fallback = pg_field_fast(cols[4]).or_else(|| pg_field_fast(cols[5]));
                let (Some(raw_bk), raw_compat_sig) = normalize_building_key_and_compat_with_line2(
                    first_line.as_deref(),
                    second_line.as_deref(),
                    postal_code.as_deref(),
                    fallback,
                ) else {
                    acc.skipped += 1;
                    return Ok(());
                };
                let (bk, effective_compat_sig) =
                    resolve_aliased_building(&ctx.refs.aliases, npi, &raw_bk, raw_compat_sig);
                let (pid, is_first_party_operator) =
                    if let Some(&(id, is_fp)) = ctx.refs.fhir_src_map.get(source_id) {
                        (id, is_fp)
                    } else if let Some(&id) = fallback_src_cache.get(source_id) {
                        (id, false)
                    } else {
                        let p = normalize_payer_parent_key(Some(source_id), None, None);
                        let id = intern_parent_shared(ctx.interner_lock, p)?;
                        fallback_src_cache.insert(source_id.to_owned(), id);
                        (id, false)
                    };
                let base_bldg_hash = xxh3_64(bk.as_bytes());
                let compat_sig_id = sig_cache.intern(&effective_compat_sig);
                let office_key = street_office_key(cols[5], "street", false);
                let sh = (npi as usize) % ctx.args.shards;
                write_payer_rec(
                    local_bufs.buffer_mut(sh),
                    PayerRec {
                        npi,
                        channel: b'f',
                        parent_id: pid,
                        base_bldg_hash,
                        bldg_hash: base_bldg_hash,
                        compat_sig_id,
                        office_key,
                        is_first_party_operator,
                    },
                )?;
                local_bufs.maybe_flush(sh, ctx.payer_pool)?;
                acc.accepted += 1;
                if ctx.should_sample && npi % ctx.args.sample_mod == 0 {
                    acc.sample_bldg
                        .entry(base_bldg_hash)
                        .or_insert_with(|| bk.to_owned());
                    acc.sample_fhir.entry(npi).or_default().push((
                        base_bldg_hash,
                        compat_sig_id,
                        pid,
                    ));
                }
                Ok(())
            })?;
            local_bufs.flush_all(ctx.payer_pool)?;
            Ok(acc)
        })
        .collect();

    for acc in fhir_accs? {
        counters.total_fhir_rows_in += acc.total_in;
        counters.fhir_rows_accepted += acc.accepted;
        counters.fhir_rows_excluded_mailbox += acc.mailbox;
        counters.fhir_rows_excluded_stale_source += acc.stale;
        counters.fhir_rows_skipped += acc.skipped;
        merge_sample_bldg_keys(&mut sample_raw.bldg_keys, acc.sample_bldg);
        for (npi, rows) in acc.sample_fhir {
            sample_raw.fhir_raw.entry(npi).or_default().extend(rows);
        }
    }
    eprintln!(
        "[{:.1}s] partitioned {} FHIR rows ({} accepted, {} mailbox, {} stale, {} skipped)",
        ctx.t0.elapsed().as_secs_f64(),
        counters.total_fhir_rows_in,
        counters.fhir_rows_accepted,
        counters.fhir_rows_excluded_mailbox,
        counters.fhir_rows_excluded_stale_source,
        counters.fhir_rows_skipped
    );
    Ok(())
}

fn resolve_mrf_parent_id(
    raw_issuer_id: &str,
    raw_issuer_name: &str,
    raw_source_url: &str,
    issuer_parents: &HashMap<String, (String, String)>,
    interner_lock: &RwLock<ParentInterner>,
    mrf_key_cache: &mut HashMap<u64, (String, String, String, u16)>,
) -> io::Result<u16> {
    let raw_hash = hash_mrf_raw_key(raw_issuer_id, raw_issuer_name, raw_source_url);
    if let Some((k0, k1, k2, id)) = mrf_key_cache.get(&raw_hash)
        && k0 == raw_issuer_id
        && k1 == raw_issuer_name
        && k2 == raw_source_url
    {
        return Ok(*id);
    }
    let issuer_id_cow = pg_unescape_cow(raw_issuer_id);
    let issuer_id = issuer_id_cow.as_deref().unwrap_or("");
    let issuer_name = pg_unescape_cow(raw_issuer_name);
    let issuer_name_str = issuer_name.as_deref().unwrap_or("").trim_matches(' ');
    let source_url = pg_unescape_cow(raw_source_url);
    let source_url_str = source_url.as_deref().unwrap_or("");
    let (reg_company, reg_group) = issuer_parents
        .get(issuer_id)
        .map(|(c, g)| (c.trim_matches(' '), g.trim_matches(' ')))
        .unwrap_or(("", ""));
    let effective_org =
        if !issuer_name_str.is_empty() && !issuer_name_str.bytes().all(|b| b.is_ascii_digit()) {
            issuer_name_str
        } else if !reg_company.is_empty() {
            reg_company
        } else if !issuer_name_str.is_empty() {
            issuer_name_str
        } else {
            issuer_id
        };
    let effective_group = if !reg_group.is_empty() {
        Some(reg_group)
    } else if !reg_company.is_empty() {
        Some(reg_company)
    } else {
        None
    };
    let p = normalize_payer_parent_key(Some(effective_org), Some(source_url_str), effective_group);
    let id = intern_parent_shared(interner_lock, p)?;
    if mrf_key_cache.len() < 65_536 {
        mrf_key_cache.insert(
            raw_hash,
            (
                raw_issuer_id.to_owned(),
                raw_issuer_name.to_owned(),
                raw_source_url.to_owned(),
                id,
            ),
        );
    }
    Ok(id)
}

/// Expected MRF TSV (8 or 9 cols):
/// 0:npi, 1:first_line, 2:second_line, 3:postal_code, 4:address_key,
/// 5:issuer_id, 6:issuer_name, 7:source_url, 8:premise_key (optional)
fn partition_mrf_rows(
    ctx: &PayerIngestContext<'_>,
    counters: &mut IngestCounters,
    sample_raw: &mut SampleIngestRaw,
) -> io::Result<()> {
    let mrf_chunks = plan_tsv_chunks(
        &ctx.args.mrf,
        ctx.target_ingest_chunks,
        MIN_PARALLEL_INGEST_CHUNK_BYTES,
    )?;

    let mrf_accs: Result<Vec<MrfChunkAcc>, io::Error> = mrf_chunks
        .par_iter()
        .map(|chunk| {
            let mut local_bufs = LocalShardBuffers::new(ctx.args.shards, LOCAL_SHARD_FLUSH_BYTES);
            let mut sig_cache = LocalCompatSigCache::new(ctx.compat_interner_lock);
            let mut mrf_key_cache: HashMap<u64, (String, String, String, u16)> = HashMap::new();
            let mut acc = MrfChunkAcc {
                total_in: 0,
                accepted: 0,
                mailbox: 0,
                skipped: 0,
                sample_mrf: HashMap::new(),
                sample_bldg: HashMap::new(),
            };
            for_each_tsv_line(chunk, |line| {
                acc.total_in += 1;
                let (cols, col_count) = split_tsv_fixed::<9>(line);
                if col_count < 8 {
                    acc.skipped += 1;
                    return Ok(());
                }
                let Some(npi) = pg_field_fast(cols[0]).and_then(|s| s.parse::<u64>().ok()) else {
                    acc.skipped += 1;
                    return Ok(());
                };
                let first_line = pg_unescape_cow(cols[1]);
                let second_line = pg_unescape_cow(cols[2]);
                if is_mailbox_lines(first_line.as_deref(), second_line.as_deref()) {
                    acc.mailbox += 1;
                    return Ok(());
                }
                let postal_code = pg_unescape_cow(cols[3]);
                let fallback = (col_count >= 9)
                    .then(|| pg_field_fast(cols[8]))
                    .flatten()
                    .or_else(|| pg_field_fast(cols[4]));
                let (Some(raw_bk), raw_compat_sig) = normalize_building_key_and_compat_with_line2(
                    first_line.as_deref(),
                    second_line.as_deref(),
                    postal_code.as_deref(),
                    fallback,
                ) else {
                    acc.skipped += 1;
                    return Ok(());
                };
                let (bk, effective_compat_sig) =
                    resolve_aliased_building(&ctx.refs.aliases, npi, &raw_bk, raw_compat_sig);
                let pid = resolve_mrf_parent_id(
                    cols[5],
                    cols[6],
                    cols[7],
                    &ctx.refs.issuer_parents,
                    ctx.interner_lock,
                    &mut mrf_key_cache,
                )?;
                let base_bldg_hash = xxh3_64(bk.as_bytes());
                let compat_sig_id = sig_cache.intern(&effective_compat_sig);
                let office_key = street_office_key(cols[4], "street", false);
                let sh = (npi as usize) % ctx.args.shards;
                write_payer_rec(
                    local_bufs.buffer_mut(sh),
                    PayerRec {
                        npi,
                        channel: b'm',
                        parent_id: pid,
                        base_bldg_hash,
                        bldg_hash: base_bldg_hash,
                        compat_sig_id,
                        office_key,
                        is_first_party_operator: false,
                    },
                )?;
                local_bufs.maybe_flush(sh, ctx.payer_pool)?;
                acc.accepted += 1;
                if ctx.should_sample && npi % ctx.args.sample_mod == 0 {
                    acc.sample_bldg
                        .entry(base_bldg_hash)
                        .or_insert_with(|| bk.to_owned());
                    acc.sample_mrf.entry(npi).or_default().push((
                        base_bldg_hash,
                        compat_sig_id,
                        pid,
                    ));
                }
                Ok(())
            })?;
            local_bufs.flush_all(ctx.payer_pool)?;
            Ok(acc)
        })
        .collect();

    for acc in mrf_accs? {
        counters.total_mrf_rows_in += acc.total_in;
        counters.mrf_rows_accepted += acc.accepted;
        counters.mrf_rows_excluded_mailbox += acc.mailbox;
        counters.mrf_rows_skipped += acc.skipped;
        merge_sample_bldg_keys(&mut sample_raw.bldg_keys, acc.sample_bldg);
        for (npi, rows) in acc.sample_mrf {
            sample_raw.mrf_raw.entry(npi).or_default().extend(rows);
        }
    }
    eprintln!(
        "[{:.1}s] partitioned {} MRF rows ({} accepted, {} mailbox, {} skipped, {} distinct parent keys)",
        ctx.t0.elapsed().as_secs_f64(),
        counters.total_mrf_rows_in,
        counters.mrf_rows_accepted,
        counters.mrf_rows_excluded_mailbox,
        counters.mrf_rows_skipped,
        ctx.interner_lock.read().unwrap().names.len()
    );
    Ok(())
}

pub(super) struct PayerPartitionInput<'a> {
    pub args: &'a Args,
    pub refs: &'a ReferenceInputs,
    pub compat_interner_lock: &'a RwLock<CompatSigInterner>,
    pub target_ingest_chunks: usize,
    pub should_sample: bool,
    pub t0: Instant,
}

pub(super) fn partition_payer_rows(
    input: PayerPartitionInput<'_>,
    interner: ParentInterner,
    counters: &mut IngestCounters,
    sample_raw: &mut SampleIngestRaw,
) -> io::Result<ParentInterner> {
    let payer_paths: Vec<PathBuf> = (0..input.args.shards)
        .map(|s| shard_path(&input.args.work_dir, "payer", s))
        .collect();
    let payer_pool = ShardFilePool::create(&payer_paths)?;
    let interner_lock = RwLock::new(interner);
    let payer_ctx = PayerIngestContext {
        args: input.args,
        refs: input.refs,
        compat_interner_lock: input.compat_interner_lock,
        interner_lock: &interner_lock,
        payer_pool: &payer_pool,
        target_ingest_chunks: input.target_ingest_chunks,
        should_sample: input.should_sample,
        t0: input.t0,
    };

    if !input.args.fhir.is_empty() {
        partition_fhir_rows(&payer_ctx, counters, sample_raw)?;
    }
    if !input.args.mrf.is_empty() {
        partition_mrf_rows(&payer_ctx, counters, sample_raw)?;
    }
    payer_pool.flush_all()?;
    Ok(interner_lock.into_inner().unwrap())
}
