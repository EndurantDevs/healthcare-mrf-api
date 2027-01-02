// Licensed under the HealthPorta Non-Commercial License (see LICENSE).
//! Phase 4 Rayon-parallel K-shard scoring driver, shard I/O, and streaming output buffering.

use std::collections::HashSet;
use std::fs::{self, File};
use std::io::{self, BufWriter, Write};
use std::sync::Mutex;

use rayon::prelude::*;

use ptg2_scanner::address_corroboration::SourceReliability;
use ptg2_scanner::address_corroboration_v9_suite::CompatSigInterner;

use super::cli_and_cutoffs::Args;
use super::npi_scoring::{score_and_emit_npi, NpiShardSlice};
use super::reference_inputs::ReferenceInputs;
use super::row_output::NpiEmitBuffers;
use super::shard_records::{read_payer_shard, read_stage_shard, read_tax_shard, shard_path};
use super::stats_output::CalibrationState;
use super::v14_calibration::{remap_payer_shard, sort_stage_and_payer_for_npi};

pub(super) struct ShardScoringContext<'a> {
    pub args: &'a Args,
    pub refs: &'a ReferenceInputs,
    pub compat_interner: &'a CompatSigInterner,
    pub parent_names: &'a [String],
    pub parent_remap: &'a [u16],
    pub default_fhir_rel: SourceReliability,
    pub default_mrf_rel: SourceReliability,
    pub calib: &'a CalibrationState,
}

#[derive(Default)]
pub(super) struct ShardAgg {
    pub tier_counts: [u64; 5],
    pub ge_45: u64,
    pub credit_rows: u64,
}

fn flush_scores_buf(
    out_scores: &mut Vec<u8>,
    shard_scores_writer: &mut Option<BufWriter<File>>,
    scores_file: Option<&Mutex<BufWriter<File>>>,
) -> io::Result<()> {
    if out_scores.is_empty() {
        return Ok(());
    }
    if let Some(w) = shard_scores_writer.as_mut() {
        w.write_all(out_scores)?;
    } else if let Some(sf) = scores_file {
        let mut guard = sf.lock().unwrap();
        guard.write_all(out_scores)?;
    }
    out_scores.clear();
    Ok(())
}

fn flush_credits_buf(
    out_credits: &mut Vec<u8>,
    credits_file: Option<&Mutex<BufWriter<File>>>,
) -> io::Result<()> {
    if let Some(cf) = credits_file
        && !out_credits.is_empty()
    {
        let mut guard = cf.lock().unwrap();
        guard.write_all(out_credits)?;
        out_credits.clear();
    }
    Ok(())
}

fn score_single_shard(
    sh: usize,
    ctx: &ShardScoringContext<'_>,
    scores_file: Option<&Mutex<BufWriter<File>>>,
    credits_file: Option<&Mutex<BufWriter<File>>>,
) -> io::Result<ShardAgg> {
    let mut srows = read_stage_shard(&shard_path(&ctx.args.work_dir, "stage", sh))?;
    if srows.is_empty() {
        return Ok(ShardAgg::default());
    }
    let mut shard_scores_writer = match ctx.args.scores_shards_dir {
        Some(ref dir) => Some(BufWriter::with_capacity(
            1024 * 1024,
            File::create(dir.join(format!("scores_{sh:03}.tsv")))?,
        )),
        None => None,
    };
    let mut prows = read_payer_shard(&shard_path(&ctx.args.work_dir, "payer", sh))?;
    let mut trows = if ctx.args.npi_taxonomy.is_some() {
        read_tax_shard(&shard_path(&ctx.args.work_dir, "tax", sh))?
    } else {
        Vec::new()
    };
    remap_payer_shard(
        &mut prows,
        ctx.parent_remap,
        &ctx.calib.clone_map_f,
        &ctx.calib.clone_map_m,
    );
    sort_stage_and_payer_for_npi(&mut srows, &mut prows);
    trows.sort_unstable_by_key(|t| t.npi);

    let mut out_scores = Vec::<u8>::with_capacity(1024 * 1024);
    let mut out_credits = Vec::<u8>::with_capacity(512 * 1024);
    let mut agg = ShardAgg::default();

    let mut confirmed_offices: HashSet<(u64, [u8; 16])> = HashSet::new();
    let mut npi_pri_lic_states: Vec<[u8; 2]> = Vec::new();
    let mut si = 0usize;
    let mut pi = 0usize;
    let mut ti = 0usize;
    while si < srows.len() {
        let npi = srows[si].npi;
        let s_start = si;
        while si < srows.len() && srows[si].npi == npi {
            si += 1;
        }
        let npi_stage = &mut srows[s_start..si];
        while pi < prows.len() && prows[pi].npi < npi {
            pi += 1;
        }
        let p_start = pi;
        while pi < prows.len() && prows[pi].npi == npi {
            pi += 1;
        }
        let npi_payer = &mut prows[p_start..pi];
        while ti < trows.len() && trows[ti].npi < npi {
            ti += 1;
        }
        let mut is_telehealth_spec = false;
        npi_pri_lic_states.clear();
        while ti < trows.len() && trows[ti].npi == npi {
            is_telehealth_spec |= trows[ti].is_telehealth;
            for &st in &trows[ti].pri_lic_states {
                if !npi_pri_lic_states.contains(&st) {
                    npi_pri_lic_states.push(st);
                }
            }
            ti += 1;
        }

        let mut npi_slice = NpiShardSlice {
            npi,
            stage: npi_stage,
            payer: npi_payer,
            is_telehealth_spec,
            pri_lic_states: &npi_pri_lic_states,
        };
        let mut emit_bufs = NpiEmitBuffers {
            out_scores: &mut out_scores,
            out_credits: &mut out_credits,
            emit_credits: credits_file.is_some(),
        };
        score_and_emit_npi(
            &mut npi_slice,
            ctx,
            &mut confirmed_offices,
            &mut emit_bufs,
            &mut agg,
        )?;

        if out_scores.len() >= 1024 * 1024 {
            flush_scores_buf(&mut out_scores, &mut shard_scores_writer, scores_file)?;
        }
        if credits_file.is_some() && out_credits.len() >= 1024 * 1024 {
            flush_credits_buf(&mut out_credits, credits_file)?;
        }
    }

    flush_scores_buf(&mut out_scores, &mut shard_scores_writer, scores_file)?;
    if let Some(mut w) = shard_scores_writer {
        w.flush()?;
    }
    flush_credits_buf(&mut out_credits, credits_file)?;
    Ok(agg)
}

pub(super) fn score_all_shards(ctx: &ShardScoringContext<'_>) -> io::Result<ShardAgg> {
    let scores_file = match ctx.args.scores_out {
        Some(ref p) => Some(Mutex::new(BufWriter::with_capacity(
            2 * 1024 * 1024,
            File::create(p)?,
        ))),
        None => None,
    };
    if let Some(ref dir) = ctx.args.scores_shards_dir {
        fs::create_dir_all(dir)?;
    }
    let credits_file = match ctx.args.credits_out {
        Some(ref p) => Some(Mutex::new(BufWriter::with_capacity(
            2 * 1024 * 1024,
            File::create(p)?,
        ))),
        None => None,
    };

    let shard_results: Result<Vec<ShardAgg>, io::Error> = (0..ctx.args.shards)
        .into_par_iter()
        .map(|sh| score_single_shard(sh, ctx, scores_file.as_ref(), credits_file.as_ref()))
        .collect();

    let aggs = shard_results?;
    if let Some(sf) = scores_file {
        sf.into_inner().unwrap().flush()?;
    }
    if let Some(cf) = credits_file {
        cf.into_inner().unwrap().flush()?;
    }

    let mut total = ShardAgg::default();
    for a in aggs {
        for (sum, delta) in total.tier_counts.iter_mut().zip(a.tier_counts) {
            *sum += delta;
        }
        total.ge_45 += a.ge_45;
        total.credit_rows += a.credit_rows;
    }
    Ok(total)
}
