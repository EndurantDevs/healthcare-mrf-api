//! Bounded-memory, Rayon-parallel streaming address corroboration scorer.
//!
//! Consumes PostgreSQL `COPY TO STDOUT` TSV exports (or named FIFOs), radix-shards
//! rows by `npi % shards` into compact binary temp files, runs unsupervised clone
//! clustering, complete-linkage echo-family clustering, and 10-iteration GLS-tempered
//! Dawid-Skene EM on a deterministic NPI sample (`npi % sample_mod == 0`), and writes
//! PostgreSQL `COPY FROM STDIN` TSV files for unified address scores. Optional
//! `--credits-out` is a diagnostic export of V11 complete LOO debits (the zero-evidence
//! step is already folded into each debit, matching inline `_complete_debit: 1` JSONB).

use std::collections::{BTreeMap, HashMap, HashSet};
use std::env;
use std::fs::{self, File};
use std::io::{self, BufWriter, Write};
use std::path::Path;
use std::time::Instant;

use rayon::prelude::*;
use serde::Serialize;

use ptg2_scanner::address_canon::ADDRESS_CANON_RULESET_VERSION;
use ptg2_scanner::address_corroboration::{
    haversine_miles, DistanceAnchorCandidate, EmBuildingSample, EmModel, EmNpiSample,
    SourceReliability, ANCHOR_CORROBORATION_MIN_PAYERS, BELOW_DEFAULT_LOGIT,
    BUILDING_IDENTITY_VERSION, HIGH_RHO_DIAGNOSTIC_MAX_PAIRS, SCORING_VERSION,
};
use ptg2_scanner::address_corroboration_v10::quantize_f32_for_storage;
use ptg2_scanner::address_corroboration_v11::{
    is_informative_source, V11ActivePayer, V11BuildingOutput,
};
use ptg2_scanner::address_corroboration_v14::{
    compute_payer_captivity, detect_campus_anchors_v14, evaluate_stale_doc_revocation_v14,
    extend_anchor_geos_v14, merge_office_v13_v14, score_npi_v14, select_building_captivity,
    select_distance_anchors_v14, BuildingCaptivity, OfficeMergeInput, PayerCaptivityInput,
    V14ActivePayer, V14BuildingInput, V14BuildingOutput, V14CampusBuilding, V14RelocBuilding,
    V14RelocContext, V14RevokeStaleDocInput, V14StaleDocBuildingMeta, CAPTIVE_RELOC_MIN_ALPHA,
    ROUTE_B_MIN_SENSITIVITY_P, SMALL_SOURCE_MAX_NPIS,
};
use ptg2_scanner::address_corroboration_v14_calib::{
    compute_small_covered_states, finalize_captive_buildings, fit_small_sources_frozen_em,
    load_pinned_captive_buildings, CaptiveBldgAcc, CaptiveBuildingOut, SmallEmFitInput,
    ValidatedPinnedCaptive, SMALL_SOURCE_EM_MAX_ITERS,
};
use ptg2_scanner::address_corroboration_v8::{
    format_covered_states, format_echo_family_meta, serialize_row_payer_logits_v14,
    SampleAnchorMeta,
};
use ptg2_scanner::address_corroboration_v9_suite::{CompatSigInterner, SuiteConflictDecision};

const COPY_PROTOCOL: &str = "address-corroboration/10";

#[path = "address_corroboration_score/cli_and_cutoffs.rs"]
mod cli_and_cutoffs;
#[path = "address_corroboration_score/ingest_partition.rs"]
mod ingest_partition;
#[path = "address_corroboration_score/npi_scoring.rs"]
mod npi_scoring;
#[path = "address_corroboration_score/payer_ingest.rs"]
mod payer_ingest;
#[path = "address_corroboration_score/pinned_stats.rs"]
mod pinned_stats;
#[path = "address_corroboration_score/reference_inputs.rs"]
mod reference_inputs;
#[path = "address_corroboration_score/row_output.rs"]
mod row_output;
#[path = "address_corroboration_score/sample_em_fit.rs"]
mod sample_em_fit;
#[path = "address_corroboration_score/shard_records.rs"]
mod shard_records;
#[path = "address_corroboration_score/shard_scoring.rs"]
mod shard_scoring;
#[path = "address_corroboration_score/stats_output.rs"]
mod stats_output;
#[path = "address_corroboration_score/v14_calibration.rs"]
mod v14_calibration;
#[path = "address_corroboration_score/v14_scoring.rs"]
mod v14_scoring;

use cli_and_cutoffs::{
    parse_args, Args, FLAG_IS_CMS_DOC, FLAG_IS_MAIL, FLAG_IS_ORG, FLAG_IS_PECOS_FFS,
    FLAG_IS_PRIMARY, FLAG_PREC_CITY_ZIP, FLAG_PREC_UNKNOWN,
};
use ingest_partition::{partition_ingest_inputs, IngestPartitionOutput};
use pinned_stats::{
    ensure_outputs_do_not_alias_stats_in, load_pinned_stats, BldgMeta, ValidatedPinnedStat,
};
use reference_inputs::{build_site_suite_decisions, load_reference_inputs, resolve_npi_sites};
use sample_em_fit::{build_or_fit_calibration, CalibrationInputs, PreparedCalibration};
use shard_records::{
    read_payer_shard, read_stage_shard, shard_path, write_pg_escaped, ParentInterner, PayerRec,
    StageRec,
};
use shard_scoring::{score_all_shards, ShardScoringContext};
use stats_output::{write_stats_report, CalibrationState, StatsReportCounters};

fn main() {
    let raw_args: Vec<String> = env::args().skip(1).collect();
    if raw_args.len() == 1 && raw_args[0] == "--protocol-version" {
        println!("{COPY_PROTOCOL}");
        return;
    }
    if raw_args.len() == 1 && raw_args[0] == "--capabilities" {
        println!("resolve-aliases,unify,unify-v2,unify-v3");
        return;
    }
    if raw_args.first().map(String::as_str) == Some("resolve-aliases") {
        if let Err(err) =
            ptg2_scanner::address_office_aliases::run_resolve_aliases_cli(&raw_args[1..])
        {
            eprintln!("address_corroboration_score resolve-aliases error: {err}");
            std::process::exit(1);
        }
        return;
    }
    if raw_args.first().map(String::as_str) == Some("unify") {
        match ptg2_scanner::entity_address_pipeline::run_unify_cli(&raw_args[1..]) {
            Ok(0) => return,
            Ok(code) => std::process::exit(code),
            Err(err) => {
                eprintln!("address_corroboration_score unify error: {err}");
                std::process::exit(1);
            }
        }
    }
    if let Err(err) = run() {
        eprintln!("address_corroboration_score error: {err}");
        std::process::exit(1);
    }
}

fn cleanup_work_shards(args: &Args) {
    if args.keep_work {
        return;
    }
    for sh in 0..args.shards {
        let _ = fs::remove_file(shard_path(&args.work_dir, "stage", sh));
        let _ = fs::remove_file(shard_path(&args.work_dir, "payer", sh));
        let _ = fs::remove_file(shard_path(&args.work_dir, "tax", sh));
    }
}

fn run() -> Result<(), Box<dyn std::error::Error>> {
    let t0 = Instant::now();
    let args = parse_args().map_err(io::Error::other)?;
    rayon::ThreadPoolBuilder::new()
        .num_threads(args.threads)
        .build_global()
        .ok();
    if args.captive_buildings_in.is_some() && args.stats_in.is_none() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "--captive-buildings-in requires --stats-in",
        )
        .into());
    }
    if args.stats_in.is_some() || args.captive_buildings_in.is_some() {
        ensure_outputs_do_not_alias_stats_in(&args)?;
    }
    fs::create_dir_all(&args.work_dir)?;
    if let Some(ref dir) = args.scores_shards_dir {
        fs::create_dir_all(dir)?;
    }
    let pinned_stats = match &args.stats_in {
        Some(path) => {
            ensure_outputs_do_not_alias_stats_in(&args)?;
            Some(load_pinned_stats(path)?)
        }
        None => None,
    };
    let pinned_captive = match &args.captive_buildings_in {
        Some(path) => Some(load_pinned_captive_buildings(path)?),
        None => None,
    };
    let is_pinned = pinned_stats.is_some();

    let mut interner = ParentInterner::new();
    let refs = load_reference_inputs(&args, &mut interner)?;

    let IngestPartitionOutput {
        compat_interner,
        interner,
        counters,
        sample_raw,
    } = partition_ingest_inputs(&args, &refs, interner, !is_pinned, t0)?;

    let PreparedCalibration {
        interner,
        parent_remap,
        default_fhir_rel,
        default_mrf_rel,
        calib,
    } = build_or_fit_calibration(
        CalibrationInputs {
            args: &args,
            pinned_stats: pinned_stats.as_deref(),
            pinned_captive: pinned_captive.as_deref(),
            compat_interner: &compat_interner,
            t0,
        },
        interner,
        sample_raw,
    )?;

    let shard_agg = score_all_shards(&ShardScoringContext {
        args: &args,
        refs: &refs,
        compat_interner: &compat_interner,
        parent_names: &interner.names,
        parent_remap: &parent_remap,
        default_fhir_rel,
        default_mrf_rel,
        calib: &calib,
    })?;

    if let Some(ref sp) = args.stats_out {
        let report_counters = StatsReportCounters {
            is_pinned,
            total_stage_rows_in: counters.total_stage_rows_in,
            total_stage_rows: counters.total_stage_rows,
            stage_rows_skipped: counters.stage_rows_skipped,
            stage_rows_mailbox: counters.stage_rows_mailbox,
            credit_rows: shard_agg.credit_rows,
            total_fhir_rows_in: counters.total_fhir_rows_in,
            fhir_rows_accepted: counters.fhir_rows_accepted,
            fhir_rows_excluded_mailbox: counters.fhir_rows_excluded_mailbox,
            fhir_rows_excluded_stale_source: counters.fhir_rows_excluded_stale_source,
            fhir_rows_skipped: counters.fhir_rows_skipped,
            total_mrf_rows_in: counters.total_mrf_rows_in,
            mrf_rows_accepted: counters.mrf_rows_accepted,
            mrf_rows_excluded_mailbox: counters.mrf_rows_excluded_mailbox,
            mrf_rows_skipped: counters.mrf_rows_skipped,
            ge_45: shard_agg.ge_45,
            tier_counts: shard_agg.tier_counts,
            elapsed_seconds: t0.elapsed().as_secs_f64(),
        };
        write_stats_report(
            sp,
            &report_counters,
            calib,
            refs.dropped_fhir_sources,
            &interner,
        )?;
    }

    cleanup_work_shards(&args);

    eprintln!(
        "[{:.1}s] done: {} stage rows, {} credits, {} rows >= 45, tiers={:?}",
        t0.elapsed().as_secs_f64(),
        counters.total_stage_rows,
        shard_agg.credit_rows,
        shard_agg.ge_45,
        shard_agg.tier_counts
    );
    Ok(())
}

#[cfg(test)]
mod copy_escape_tests {
    use super::*;
    use cli_and_cutoffs::{
        format_credit_2_pg, parse_iso_ymd, resolve_cutoff_dates, sum_credits_ascending,
    };
    use pinned_stats::{validate_pinned_stats_raw, PinnedStatEntryRaw};
    use ptg2_scanner::address_canon::parse_street_and_unit_norm;
    use ptg2_scanner::address_corroboration::{
        is_mailbox_lines, normalize_building_key_and_compat_with_line2, per_npi_fanout_credit,
    };
    use reference_inputs::load_hospitals;
    use shard_records::{pg_unescape, pg_unescape_cow};
    use xxhash_rust::xxh3::xxh3_64;

    #[test]
    fn pg_copy_decode_preserves_control_characters_for_canon_parity() {
        let decoded_room = pg_unescape_cow(r"Room\v405").expect("room");
        assert_eq!(decoded_room.as_ref(), "Room\u{000b}405");
        let (_, unit_room) =
            parse_street_and_unit_norm(Some("100 Main St"), Some(decoded_room.as_ref()));
        assert_eq!(unit_room, "rm405");

        let decoded_pmb = pg_unescape_cow(r"PMB\v18").expect("pmb");
        assert_eq!(decoded_pmb.as_ref(), "PMB\u{000b}18");
        assert!(is_mailbox_lines(
            Some("100 Main St"),
            Some(decoded_pmb.as_ref())
        ));

        let decoded_ctrl = pg_unescape(r"A\bB\fC\vD\tE\nF\rG\\H").expect("ctrl");
        assert_eq!(decoded_ctrl, "A\u{0008}B\u{000c}C\u{000b}D\tE\nF\rG\\H");

        let mut buf = Vec::new();
        write_pg_escaped(&mut buf, &decoded_ctrl).expect("write");
        assert_eq!(
            String::from_utf8(buf).expect("utf8"),
            r"A\bB\fC\vD\tE\nF\rG\\H"
        );
    }

    #[test]
    fn load_hospitals_supports_two_and_three_column_tsv_with_line2() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("hospitals.tsv");
        std::fs::write(&path, "100 Main St\t75001\n100\tRM 620\t75001\n").expect("write");
        let (by_hash, hashes) = load_hospitals(&path).expect("load_hospitals");
        let (bk1, _) = normalize_building_key_and_compat_with_line2(
            Some("100 Main St"),
            None,
            Some("75001"),
            None,
        );
        let (bk2, _) = normalize_building_key_and_compat_with_line2(
            Some("100"),
            Some("RM 620"),
            Some("75001"),
            None,
        );
        assert_eq!(bk2.as_deref(), Some("100|RM_620|75001"));
        let h1 = xxh3_64(bk1.expect("bk1").as_bytes());
        let h2 = xxh3_64(bk2.expect("bk2").as_bytes());
        assert!(hashes.contains(&h1) && by_hash.contains_key(&h1));
        assert!(hashes.contains(&h2) && by_hash.contains_key(&h2));
    }

    #[test]
    fn parse_iso_ymd_validates_calendar_days_and_credit_rounding_matches_pg() {
        assert_eq!(parse_iso_ymd("2024-02-29"), Some((2024, 2, 29)));
        assert_eq!(parse_iso_ymd("2025-02-29"), None);
        assert_eq!(parse_iso_ymd("2025-02-31"), None);
        assert_eq!(parse_iso_ymd("2025-04-31"), None);
        assert_eq!(parse_iso_ymd("2025-13-01"), None);
        assert_eq!(format_credit_2_pg(0.0), "0.00");
        assert_eq!(format_credit_2_pg(0.004999), "0.00");
        assert_eq!(format_credit_2_pg(0.005), "0.01");
        assert_eq!(format_credit_2_pg(0.125), "0.13");
        assert_eq!(format_credit_2_pg(1.0 / 64.0_f64.sqrt()), "0.13");
        let terms = [
            1.0 / 16.0_f64.sqrt(),
            1.0 / 25.0_f64.sqrt(),
            1.0 / 64.0_f64.sqrt(),
        ];
        for [a, b, c] in [
            [0, 1, 2],
            [0, 2, 1],
            [1, 0, 2],
            [1, 2, 0],
            [2, 0, 1],
            [2, 1, 0],
        ] {
            assert_eq!(format_credit_2_pg(terms[a] + terms[b] + terms[c]), "0.58");
        }
        assert_eq!(format_credit_2_pg(9999.985), "9999.99");
        assert_eq!(format_credit_2_pg(12_345.67), "9999.99");
        // 17-payer tie (8x1, 8x25, 1x64 = 9.725): ascending order gives exact 9.73 regardless of input order.
        let mut forward: Vec<(f64, &str)> = Vec::new();
        for _ in 0..8 {
            forward.push((per_npi_fanout_credit(1), "A"));
        }
        for _ in 0..8 {
            forward.push((per_npi_fanout_credit(25), "B"));
        }
        forward.push((per_npi_fanout_credit(64), "C"));
        let mut reverse = forward.clone();
        reverse.reverse();
        assert_eq!(
            format_credit_2_pg(sum_credits_ascending(&mut forward)),
            "9.73"
        );
        assert_eq!(
            format_credit_2_pg(sum_credits_ascending(&mut reverse)),
            "9.73"
        );
        // Cutoff ordering guard rejects stale >= recent or inverted 12m/6m cutoffs.
        assert_eq!(
            resolve_cutoff_dates("2024-12-17".to_owned(), None, None, None).expect("derived"),
            (
                "2024-12-17".to_owned(),
                "2021-12-17".to_owned(),
                "2025-12-17".to_owned(),
                "2026-06-17".to_owned(),
            )
        );
        assert_eq!(
            resolve_cutoff_dates(
                "2024-12-17".to_owned(),
                Some("2021-12-17".to_owned()),
                Some("2025-12-17".to_owned()),
                Some("2026-06-17".to_owned()),
            )
            .expect("explicit valid"),
            (
                "2024-12-17".to_owned(),
                "2021-12-17".to_owned(),
                "2025-12-17".to_owned(),
                "2026-06-17".to_owned(),
            )
        );
        assert!(resolve_cutoff_dates(
            "2024-12-17".to_owned(),
            Some("2024-12-17".to_owned()),
            None,
            None,
        )
        .is_err());
        assert!(resolve_cutoff_dates(
            "2024-12-17".to_owned(),
            Some("2025-01-01".to_owned()),
            None,
            None,
        )
        .is_err());
        assert!(resolve_cutoff_dates(
            "2024-12-17".to_owned(),
            None,
            Some("2026-06-17".to_owned()),
            Some("2025-12-17".to_owned()),
        )
        .is_err());
    }

    #[test]
    fn pinned_stats_validation_and_interner_capacity_fail_closed() {
        let valid_json = format!(
            r#"[
              {{"channel":"f","parent_key":"ORG:ROOT","n_npis":500,"llr_pos":1.23456789,"llr_neg":-0.375,
                "sensitivity_p":null,"false_positive_q":null,"scoring_version":{SCORING_VERSION},
                "canonical_parent_key":null,"covered_states":"{{CA,TX}}","high_rho_peers":{{"_family":"ORG:FAM"}}}},
              {{"channel":"m","parent_key":"ORG:ROOT","n_npis":0,"llr_pos":0.0,"llr_neg":0.0,
                "scoring_version":{SCORING_VERSION},"canonical_parent_key":null,"covered_states":["NY"],
                "high_rho_peers":{{"_family":"ORG:FAM"}}}},
              {{"channel":"f","parent_key":"ORG:CLONE","n_npis":0,"llr_pos":1.23456789,"llr_neg":-0.375,
                "scoring_version":{SCORING_VERSION},"canonical_parent_key":"ORG:ROOT","covered_states":"{{}}",
                "high_rho_peers":{{"_family":"ORG:FAM"}}}}
            ]"#
        );
        let raw: Vec<PinnedStatEntryRaw> = serde_json::from_str(&valid_json).expect("valid");
        let validated = validate_pinned_stats_raw(raw).expect("validated");
        assert_eq!(validated.len(), 3);
        assert_eq!(validated[0].covered_states, vec![*b"CA", *b"TX"]);
        assert_eq!(validated[0].llr_pos, Some(1.23456789_f64 as f32));
        assert_eq!(validated[1].covered_states, vec![*b"NY"]);
        assert!(validated[2].covered_states.is_empty());
        assert!(validate_pinned_stats_raw(Vec::new())
            .expect("empty")
            .is_empty());

        // Multibyte UTF-8 key (>128 bytes but <=128 chars) must be accepted to match PostgreSQL varchar(128).
        let mb_key = format!("HOST:{}", "é".repeat(120));
        assert!(mb_key.len() > 128 && mb_key.chars().count() == 125);
        let mb_json = format!(
            r#"[{{"channel":"f","parent_key":"{mb_key}","n_npis":10,"llr_pos":1.0,"llr_neg":-0.5,
                 "sensitivity_p":0.8,"false_positive_q":0.1,"scoring_version":{SCORING_VERSION},
                 "canonical_parent_key":null,"covered_states":null,"high_rho_peers":{{"_family":"{mb_key}"}}}}]"#
        );
        let mb_raw: Vec<PinnedStatEntryRaw> = serde_json::from_str(&mb_json).expect("mb valid");
        assert_eq!(validate_pinned_stats_raw(mb_raw).expect("mb ok").len(), 1);

        let over_128 = "X".repeat(129);
        let invalid_cases = [
            // Unknown field rejected by deny_unknown_fields
            format!(
                r#"[{{"channel":"f","parent_key":"A","n_npis":10,"llr_pos":1.0,"llr_neg":-0.5,"scoring_version":{SCORING_VERSION},"high_rho_peers":{{"_family":"A"}},"extra":1}}]"#
            ),
            // Wrong version
            r#"[{"channel":"f","parent_key":"A","n_npis":10,"llr_pos":1.0,"llr_neg":-0.5,"scoring_version":12,"high_rho_peers":{"_family":"A"}}]"#.to_owned(),
            // Bad channel
            format!(r#"[{{"channel":"x","parent_key":"A","n_npis":10,"llr_pos":1.0,"llr_neg":-0.5,"scoring_version":{SCORING_VERSION},"high_rho_peers":{{"_family":"A"}}}}]"#),
            // Duplicate (channel, parent_key)
            format!(
                r#"[{{"channel":"f","parent_key":"A","n_npis":10,"llr_pos":1.0,"llr_neg":-0.5,"scoring_version":{SCORING_VERSION},"high_rho_peers":{{"_family":"A"}}}},
                   {{"channel":"f","parent_key":"A","n_npis":10,"llr_pos":1.0,"llr_neg":-0.5,"scoring_version":{SCORING_VERSION},"high_rho_peers":{{"_family":"A"}}}}]"#
            ),
            // Blank or >128-char _family
            format!(r#"[{{"channel":"f","parent_key":"A","n_npis":10,"llr_pos":1.0,"llr_neg":-0.5,"scoring_version":{SCORING_VERSION},"high_rho_peers":{{"_family":"  "}}}}]"#),
            format!(r#"[{{"channel":"f","parent_key":"A","n_npis":10,"llr_pos":1.0,"llr_neg":-0.5,"scoring_version":{SCORING_VERSION},"high_rho_peers":{{"_family":"{over_128}"}}}}]"#),
            // Missing required numeric fields on populated root
            format!(r#"[{{"channel":"f","parent_key":"A","llr_pos":1.0,"llr_neg":-0.5,"scoring_version":{SCORING_VERSION},"high_rho_peers":{{"_family":"A"}}}}]"#),
            format!(r#"[{{"channel":"f","parent_key":"A","n_npis":10,"llr_neg":-0.5,"scoring_version":{SCORING_VERSION},"high_rho_peers":{{"_family":"A"}}}}]"#),
            format!(r#"[{{"channel":"f","parent_key":"A","n_npis":10,"llr_pos":1.0,"scoring_version":{SCORING_VERSION},"high_rho_peers":{{"_family":"A"}}}}]"#),
            // Out-of-range probabilities (including sub-f32-precision violations validated on f64)
            format!(r#"[{{"channel":"f","parent_key":"A","n_npis":10,"llr_pos":1.0,"llr_neg":-0.5,"sensitivity_p":1.5,"scoring_version":{SCORING_VERSION},"high_rho_peers":{{"_family":"A"}}}}]"#),
            format!(r#"[{{"channel":"f","parent_key":"A","n_npis":10,"llr_pos":1.0,"llr_neg":-0.5,"sensitivity_p":1.00000001,"scoring_version":{SCORING_VERSION},"high_rho_peers":{{"_family":"A"}}}}]"#),
            format!(r#"[{{"channel":"f","parent_key":"A","n_npis":10,"llr_pos":1.0,"llr_neg":-0.5,"false_positive_q":-0.01,"scoring_version":{SCORING_VERSION},"high_rho_peers":{{"_family":"A"}}}}]"#),
            format!(r#"[{{"channel":"f","parent_key":"A","n_npis":10,"llr_pos":1.0,"llr_neg":-0.5,"false_positive_q":-1e-50,"scoring_version":{SCORING_VERSION},"high_rho_peers":{{"_family":"A"}}}}]"#),
            // Negative llr_pos (including sub-f32 underflow)
            format!(r#"[{{"channel":"f","parent_key":"A","n_npis":10,"llr_pos":-0.1,"llr_neg":-0.5,"scoring_version":{SCORING_VERSION},"high_rho_peers":{{"_family":"A"}}}}]"#),
            format!(r#"[{{"channel":"f","parent_key":"A","n_npis":10,"llr_pos":-1e-50,"llr_neg":-0.5,"scoring_version":{SCORING_VERSION},"high_rho_peers":{{"_family":"A"}}}}]"#),
            // Positive llr_neg (including sub-f32 underflow)
            format!(r#"[{{"channel":"f","parent_key":"A","n_npis":10,"llr_pos":1.0,"llr_neg":0.1,"scoring_version":{SCORING_VERSION},"high_rho_peers":{{"_family":"A"}}}}]"#),
            format!(r#"[{{"channel":"f","parent_key":"A","n_npis":10,"llr_pos":1.0,"llr_neg":1e-50,"scoring_version":{SCORING_VERSION},"high_rho_peers":{{"_family":"A"}}}}]"#),
            // Self-clone
            format!(r#"[{{"channel":"f","parent_key":"A","canonical_parent_key":"A","scoring_version":{SCORING_VERSION},"high_rho_peers":{{"_family":"A"}}}}]"#),
            // Dangling clone target
            format!(r#"[{{"channel":"f","parent_key":"A","canonical_parent_key":"B","scoring_version":{SCORING_VERSION},"high_rho_peers":{{"_family":"B"}}}}]"#),
            // 2-hop clone chain
            format!(
                r#"[{{"channel":"f","parent_key":"R","n_npis":10,"llr_pos":1.0,"llr_neg":-0.5,"scoring_version":{SCORING_VERSION},"high_rho_peers":{{"_family":"R"}}}},
                   {{"channel":"f","parent_key":"C1","canonical_parent_key":"R","scoring_version":{SCORING_VERSION},"high_rho_peers":{{"_family":"R"}}}},
                   {{"channel":"f","parent_key":"C2","canonical_parent_key":"C1","scoring_version":{SCORING_VERSION},"high_rho_peers":{{"_family":"R"}}}}]"#
            ),
            // Cross-channel _family disagreement
            format!(
                r#"[{{"channel":"f","parent_key":"A","n_npis":10,"llr_pos":1.0,"llr_neg":-0.5,"scoring_version":{SCORING_VERSION},"high_rho_peers":{{"_family":"F1"}}}},
                   {{"channel":"m","parent_key":"A","n_npis":10,"llr_pos":1.0,"llr_neg":-0.5,"scoring_version":{SCORING_VERSION},"high_rho_peers":{{"_family":"F2"}}}}]"#
            ),
            // Malformed covered_states
            format!(r#"[{{"channel":"f","parent_key":"A","n_npis":10,"llr_pos":1.0,"llr_neg":-0.5,"covered_states":"{{ca}}","scoring_version":{SCORING_VERSION},"high_rho_peers":{{"_family":"A"}}}}]"#),
            format!(r#"[{{"channel":"f","parent_key":"A","n_npis":10,"llr_pos":1.0,"llr_neg":-0.5,"covered_states":"CA","scoring_version":{SCORING_VERSION},"high_rho_peers":{{"_family":"A"}}}}]"#),
            format!(r#"[{{"channel":"f","parent_key":"A","n_npis":10,"llr_pos":1.0,"llr_neg":-0.5,"covered_states":["CA",null],"scoring_version":{SCORING_VERSION},"high_rho_peers":{{"_family":"A"}}}}]"#),
        ];
        for bad in invalid_cases {
            let parsed: Result<Vec<PinnedStatEntryRaw>, _> = serde_json::from_str(&bad);
            let res = parsed
                .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))
                .and_then(validate_pinned_stats_raw);
            assert!(res.is_err(), "expected validation failure for {bad}");
        }

        // Verify ParentInterner refuses silent u16 wrap at capacity.
        let mut interner = ParentInterner::new();
        for idx in 0..=usize::from(u16::MAX) {
            interner.intern(format!("P{idx}")).expect("within u16");
        }
        assert!(interner.intern("OVERFLOW".to_owned()).is_err());
    }
}
