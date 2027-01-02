// Licensed under the HealthPorta Non-Commercial License (see LICENSE).
//! Per-NPI diagnostic credit export, suite-conflict damping, and PostgreSQL COPY score formatting.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::io::{self, Write};

use ptg2_scanner::address_corroboration::{
    compat_signatures_compatible, finalize_row_score, BELOW_DEFAULT_LOGIT,
};
use ptg2_scanner::address_corroboration_v11::V11BuildingOutput;
use ptg2_scanner::address_corroboration_v14::{BuildingCaptivity, V14BuildingOutput};
use ptg2_scanner::address_corroboration_v8::{
    ceil_conservative_debit_6, serialize_row_payer_logits_with_flags,
};
use ptg2_scanner::address_corroboration_v9_suite::SuiteConflictDecision;

use super::cli_and_cutoffs::{
    format_credit_2_pg, FLAG_IS_MAIL, FLAG_PREC_CITY_ZIP, FLAG_PREC_UNKNOWN,
};
use super::npi_scoring::BldgPayerAgg;
use super::pinned_stats::BldgMeta;
use super::reference_inputs::build_site_suite_decisions;
use super::shard_records::{write_pg_escaped, StageRec};
use super::shard_scoring::{ShardAgg, ShardScoringContext};
use super::v14_scoring::{
    emit_v14_diagnostic_credits, serialize_v14_merged_row, V14RowMergeContext,
};

pub(super) struct NpiEmitBuffers<'a> {
    pub out_scores: &'a mut Vec<u8>,
    pub out_credits: &'a mut Vec<u8>,
    pub emit_credits: bool,
}

type V14CandidateOutput = (
    Vec<V14BuildingOutput>,
    Vec<HashMap<[u8; 16], SuiteConflictDecision>>,
);

pub(super) struct NpiRowEmitInput<'a> {
    pub npi: u64,
    pub npi_stage: &'a [StageRec],
    pub bmetas: &'a [BldgMeta<'a>],
    pub baggs: &'a [BldgPayerAgg],
    pub b_scores: &'a [V11BuildingOutput],
    pub v14_candidate: Option<&'a V14CandidateOutput>,
    pub bldg_captivities: &'a [BuildingCaptivity],
    pub confirmed_offices: &'a HashSet<(u64, [u8; 16])>,
    pub exact_office_payers: &'a HashMap<(u64, [u8; 16]), HashSet<u16>>,
    pub bldg_positive_parents: &'a [HashSet<u16>],
}

fn is_hospital_stage_row(npi: u64, r: &StageRec, ctx: &ShardScoringContext<'_>) -> bool {
    if (r.flags & FLAG_IS_MAIL) != 0 {
        return false;
    }
    let row_sig = if !r.resolved_sig.is_empty() {
        r.resolved_sig.as_str()
    } else {
        ctx.compat_interner.get(r.compat_sig_id)
    };
    let sigs_match = |sigs: &Vec<String>| {
        sigs.is_empty()
            || row_sig.is_empty()
            || sigs
                .iter()
                .any(|hsig| compat_signatures_compatible(hsig, row_sig))
    };
    ctx.refs
        .aliases
        .hospital_sigs
        .get(&(npi, r.base_bldg_hash))
        .is_some_and(sigs_match)
        || ctx
            .refs
            .hospital_sigs
            .get(&r.base_bldg_hash)
            .is_some_and(sigs_match)
}

fn emit_v11_credits_and_build_logits<'a>(
    input: &NpiRowEmitInput<'_>,
    parent_names: &'a [String],
    bufs: &mut NpiEmitBuffers<'_>,
) -> io::Result<(Vec<BTreeMap<&'a str, f64>>, u64)> {
    let mut payer_logits: Vec<BTreeMap<&'a str, f64>> = vec![BTreeMap::new(); input.bmetas.len()];
    let mut credit_rows = 0u64;
    for (i, bm) in input.bmetas.iter().enumerate() {
        let pre_suite_z = input.b_scores[i].pre_suite_logit;
        for &(ch, pid, debit) in &input.b_scores[i].complete_debits {
            let pname = &parent_names[pid as usize];
            let credit = ceil_conservative_debit_6(pre_suite_z, debit);
            payer_logits[i].insert(pname.as_str(), credit);
            if bufs.emit_credits {
                write!(&mut bufs.out_credits, "{}\t", input.npi)?;
                write_pg_escaped(&mut bufs.out_credits, bm.bk)?;
                bufs.out_credits.write_all(b"\t")?;
                write_pg_escaped(&mut bufs.out_credits, pname)?;
                writeln!(&mut bufs.out_credits, "\t{}\t{credit:.6}", char::from(ch))?;
                credit_rows += 1;
            }
        }
    }
    Ok((payer_logits, credit_rows))
}

struct FormattedScoreRow {
    d_tot: u32,
    d_f: u32,
    d_m: u32,
    fc: f64,
    mc: f64,
    min_nl: u32,
    logit_val: f64,
    score: i16,
    tier: i16,
    logits: String,
}

fn format_non_mail_stage_row(
    r: &StageRec,
    input: &NpiRowEmitInput<'_>,
    suite_decisions: &[HashMap<[u8; 16], SuiteConflictDecision>],
    payer_logits: &[BTreeMap<&str, f64>],
    parent_names: &[String],
) -> io::Result<FormattedScoreRow> {
    let bidx = input
        .bmetas
        .binary_search_by_key(&r.bldg_hash, |m| m.bh)
        .unwrap();
    let agg = input.baggs[bidx];
    let bm = &input.bmetas[bidx];
    let bscore = &input.b_scores[bidx];
    let d_count = agg.f_cnt + agg.m_cnt;
    let suite_decision = r
        .office_key
        .and_then(|key| suite_decisions[bidx].get(&key))
        .copied()
        .unwrap_or_default();
    let (gl, sc, tr, logits_json) = if let Some((v14_scores, v14_suites)) = input.v14_candidate {
        let v14_suite = r
            .office_key
            .and_then(|key| v14_suites[bidx].get(&key))
            .copied()
            .unwrap_or_default();
        serialize_v14_merged_row(&V14RowMergeContext {
            rec: r,
            bm,
            v13_score: bscore,
            v13_suite: suite_decision,
            v14_score: &v14_scores[bidx],
            v14_suite,
            captivity: input.bldg_captivities[bidx],
            parent_names,
        })?
    } else {
        let mut logit = bscore.pre_suite_logit;
        if suite_decision.should_dampen {
            logit = logit.min(BELOW_DEFAULT_LOGIT);
        }
        let suite_pivotal_parent = suite_decision
            .pivotal_parent_id
            .map(|pid| parent_names[pid as usize].as_str());
        let (gl, sc, tr) = finalize_row_score(
            logit,
            false,
            (r.flags & FLAG_PREC_UNKNOWN) != 0,
            (r.flags & FLAG_PREC_CITY_ZIP) != 0,
        );
        let is_anchored = bscore.eff_is_anchored;
        let emit_unanchored_zero = !is_anchored && (bm.has_pri || bm.has_doc);
        let capped_raw = (logit < bscore.pre_suite_logit).then_some(bscore.pre_suite_logit);
        let logits_json = serialize_row_payer_logits_with_flags(
            &payer_logits[bidx],
            is_anchored,
            emit_unanchored_zero,
            capped_raw,
            suite_pivotal_parent,
            true,
        )?;
        (gl, sc, tr, logits_json)
    };
    Ok(FormattedScoreRow {
        d_tot: d_count,
        d_f: agg.f_cnt,
        d_m: agg.m_cnt,
        fc: agg.f_cred.min(9999.99),
        mc: agg.m_cred.min(9999.99),
        min_nl: agg.min_nlocs,
        logit_val: gl,
        score: sc,
        tier: tr,
        logits: logits_json,
    })
}

fn write_score_copy_line(
    out_scores: &mut Vec<u8>,
    r: &StageRec,
    is_hosp: bool,
    row: &FormattedScoreRow,
) -> io::Result<()> {
    write_pg_escaped(out_scores, &r.location_key)?;
    out_scores.write_all(b"\t")?;
    if r.building_key.is_empty() {
        out_scores.write_all(b"\\N")?;
    } else {
        write_pg_escaped(out_scores, &r.building_key)?;
    }
    let hosp_s = if is_hosp { "t" } else { "f" };
    let logit_f32 = row.logit_val as f32;
    let fc_out = format_credit_2_pg(row.fc);
    let mc_out = format_credit_2_pg(row.mc);
    if row.min_nl > 0 {
        write!(
            out_scores,
            "\t{}\t{}\t{}\t{fc_out}\t{mc_out}\t{hosp_s}\t{}\t{logit_f32}\t{}\t{}\t",
            row.d_tot, row.d_f, row.d_m, row.min_nl, row.score, row.tier
        )?;
    } else {
        write!(
            out_scores,
            "\t{}\t{}\t{}\t{fc_out}\t{mc_out}\t{hosp_s}\t\\N\t{logit_f32}\t{}\t{}\t",
            row.d_tot, row.d_f, row.d_m, row.score, row.tier
        )?;
    }
    write_pg_escaped(out_scores, &row.logits)?;
    out_scores.write_all(b"\n")
}

pub(super) fn emit_npi_rows_and_credits(
    ctx: &ShardScoringContext<'_>,
    input: &NpiRowEmitInput<'_>,
    bufs: &mut NpiEmitBuffers<'_>,
    agg: &mut ShardAgg,
) -> io::Result<()> {
    let payer_logits = if let Some((v14_scores, _)) = input.v14_candidate {
        if bufs.emit_credits {
            agg.credit_rows += emit_v14_diagnostic_credits(
                input.npi,
                input.bmetas,
                input.b_scores,
                v14_scores,
                input.bldg_captivities,
                ctx.parent_names,
                bufs.out_credits,
            )?;
        }
        Vec::new()
    } else {
        let (logits, emitted) = emit_v11_credits_and_build_logits(input, ctx.parent_names, bufs)?;
        agg.credit_rows += emitted;
        logits
    };

    // Evaluate per-site typed subpremise conflicts and sole LOO pivotal parents.
    let suite_decisions: Vec<HashMap<[u8; 16], SuiteConflictDecision>> = input
        .bmetas
        .iter()
        .enumerate()
        .map(|(bidx, bm)| {
            build_site_suite_decisions(
                &input.npi_stage[bm.stage_start..bm.stage_end],
                bm.bh,
                input.confirmed_offices,
                input.exact_office_payers,
                &input.bldg_positive_parents[bidx],
            )
        })
        .collect();

    // Emit one COPY TSV line per stage row (including explicit reset on type='mail'/mailbox).
    for r in input.npi_stage.iter() {
        let is_mail = (r.flags & FLAG_IS_MAIL) != 0;
        let is_hosp = is_hospital_stage_row(input.npi, r, ctx);
        let row = if is_mail {
            FormattedScoreRow {
                d_tot: 0,
                d_f: 0,
                d_m: 0,
                fc: 0.0,
                mc: 0.0,
                min_nl: 0,
                logit_val: -15.0_f64,
                score: 0,
                tier: 1,
                logits: "{}".to_owned(),
            }
        } else {
            format_non_mail_stage_row(r, input, &suite_decisions, &payer_logits, ctx.parent_names)?
        };
        if !is_mail {
            let ti = ((row.tier - 1) as usize).min(4);
            agg.tier_counts[ti] += 1;
            if row.score >= 45 {
                agg.ge_45 += 1;
            }
        }
        write_score_copy_line(bufs.out_scores, r, is_hosp, &row)?;
    }
    Ok(())
}
