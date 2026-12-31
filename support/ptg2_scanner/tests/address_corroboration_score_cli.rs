// Licensed under the HealthPorta Non-Commercial License (see LICENSE).

use std::collections::HashMap;
use std::fmt::Write;
use std::fs;
use std::process::Command;

#[test]
fn corroborated_offices_keep_their_score_only_for_the_same_provider_and_suite() {
    let dir = tempfile::tempdir().unwrap();
    let mut stage = String::new();
    let mut fhir = String::new();
    let mut sources = String::new();
    let office = "00000000-0000-0000-0000-000000000000";
    let adjacent = "00000000-0000-0000-0000-000000000001";
    let best = "00000000-0000-0000-0000-000000000002";
    for i in 1..=5 {
        writeln!(
            sources,
            "s{i}\tDirectory {i}\thttps://s{i}.example\t2026-01-01\tt"
        )
        .unwrap();
    }
    for (npi, role, mask) in [
        (101, "secondary", 1),
        (102, "secondary", 0),
        (103, "practice", 4),
        (104, "primary", 1),
    ] {
        let mut add = |name, street, key, kind, bits, precision| {
            writeln!(stage, "{npi}_{name}\t{npi}\t{street}\t\\N\t00123\t\\N\t{key}\t{kind}\t{bits}\t\\N\tNY\t\\N\t\\N\t{precision}\t\\N").unwrap();
        };
        add("best", "10 Elm St", best, "primary", 5, "street");
        add(
            "office",
            "20 Center Rd Ste 1",
            office,
            "practice",
            0,
            "street",
        );
        add(
            "other",
            "20 Center Rd Ste 2",
            adjacent,
            "practice",
            0,
            "street",
        );
        add("missing", "20 Center Rd", r"\N", "practice", 0, "street");
        // Confirmation can have a different building spelling. A mailing or
        // city-level row must not confirm an adjacent office.
        add("anchor", "20 Ctr Rd Ste 1", office, role, mask, "street");
        add("mail", "20 Ctr Rd Ste 2", adjacent, "mail", 4, "street");
        add(
            "city",
            "20 Ctr Rd Ste 2",
            adjacent,
            "secondary",
            1,
            "city_zip",
        );
        for i in 1..=5 {
            writeln!(fhir, "{npi}\t10 Elm St\t\\N\t00123\t\\N\t\\N\ts{i}").unwrap();
            let exact_key = if i <= 2 { office } else { "\\N" };
            writeln!(
                fhir,
                "{npi}\t20 Center Rd\t\\N\t00123\t\\N\t{exact_key}\ts{i}"
            )
            .unwrap();
        }
    }
    let root = dir.path();
    fs::write(root.join("stage"), stage).unwrap();
    fs::write(root.join("sources"), sources).unwrap();
    fs::write(root.join("fhir"), fhir).unwrap();
    fs::write(root.join("empty_stats.json"), "[]").unwrap();
    // Pinned empty stats use fixed default payer weights. One shard
    // exercises the boundary between providers that share an office.
    let output = Command::new(env!("CARGO_BIN_EXE_address_corroboration_score"))
        .current_dir(root)
        .args([
            "--stage",
            "stage",
            "--fhir",
            "fhir",
            "--fhir-sources",
            "sources",
            "--stats-in",
            "empty_stats.json",
            "--scores-out",
            "scores",
            "--work-dir",
            "work",
            "--shards",
            "1",
        ])
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let text = fs::read_to_string(root.join("scores")).unwrap();
    let scores: HashMap<_, _> = text
        .lines()
        .map(|line| {
            let cols: Vec<_> = line.split('\t').collect();
            (cols[0], cols[10].parse::<i16>().unwrap())
        })
        .collect();
    for npi in [101, 102, 103, 104] {
        // Explicit conflicting Ste 2 without exact support stays suite-conflict dampened at 44.
        assert_eq!(scores[format!("{npi}_other").as_str()], 44);
        // Unitless 20 Center Rd (no suite conflict, 5/5 payers) smoothly avoids V10's hard 44 cliff.
        let missing_score = scores[format!("{npi}_missing").as_str()];
        assert!(missing_score >= 55, "{npi} missing scored {missing_score}");
        let score = scores[format!("{npi}_office").as_str()];
        assert!(score >= 55, "{npi} office scored {score}");
    }
}

#[test]
fn v10_cli_handles_16_col_revocation_boundary_and_wide_orgs() {
    let dir = tempfile::tempdir().unwrap();
    let mut stage = String::new();
    let mut fhir = String::new();
    let mut sources = String::new();
    for i in 1..=12 {
        writeln!(
            sources,
            "s{i}\tPlan {i}\thttps://plan{i}.example.org/fhir\t2026-01-01\tt"
        )
        .unwrap();
    }
    // NPI 201: 1-lagging-payer cross-state relocation on exact inclusive 60m cutoff (2021-12-17) -> revoked.
    writeln!(stage, "201_aa\t201\t10 Cedar St\t\\N\t01001\t\\N\t00000000-0000-0000-0000-000000000201\tprimary\t1\t2019-01-01\tAA\t40.0\t-74.0\tstreet\tindividual\t2021-12-17").unwrap();
    writeln!(stage, "201_bb\t201\t20 Birch Rd\t\\N\t02001\t\\N\t00000000-0000-0000-0000-000000000202\tpractice\t4\t\\N\tBB\t40.4\t-73.5\tstreet\tindividual\t2021-12-17").unwrap();
    writeln!(fhir, "201\t10 Cedar St\t\\N\t01001\t\\N\t\\N\ts1").unwrap();
    for i in 1..=3 {
        writeln!(fhir, "201\t20 Birch Rd\t\\N\t02001\t\\N\t\\N\ts{i}").unwrap();
    }
    // NPI 202: Same geometry, 1 day after cutoff (2021-12-18) -> NOT revoked.
    writeln!(stage, "202_aa\t202\t10 Cedar St\t\\N\t01001\t\\N\t00000000-0000-0000-0000-000000000203\tprimary\t1\t2019-01-01\tAA\t40.0\t-74.0\tstreet\tindividual\t2021-12-18").unwrap();
    writeln!(stage, "202_bb\t202\t20 Birch Rd\t\\N\t02001\t\\N\t00000000-0000-0000-0000-000000000204\tpractice\t4\t\\N\tBB\t40.4\t-73.5\tstreet\tindividual\t2021-12-18").unwrap();
    writeln!(fhir, "202\t10 Cedar St\t\\N\t01001\t\\N\t\\N\ts1").unwrap();
    for i in 1..=3 {
        writeln!(fhir, "202\t20 Birch Rd\t\\N\t02001\t\\N\t\\N\ts{i}").unwrap();
    }
    // NPI 203: Wide >64-building org exercising BldgBitset::Wide + CoContractWeightCache.
    for b in 0..70 {
        let street = format!("{} Wide Ave", 100 + b);
        writeln!(stage, "203_b{b}\t203\t{street}\t\\N\t02001\t\\N\t\\N\tpractice\t0\t\\N\tBB\t40.4\t-73.5\tstreet\torganization\t\\N").unwrap();
        if b < 68 {
            writeln!(fhir, "203\t{street}\t\\N\t02001\t\\N\t\\N\ts6").unwrap();
            writeln!(fhir, "203\t{street}\t\\N\t02001\t\\N\t\\N\ts7").unwrap();
        } else {
            writeln!(fhir, "203\t{street}\t\\N\t02001\t\\N\t\\N\ts8").unwrap();
            writeln!(fhir, "203\t{street}\t\\N\t02001\t\\N\t\\N\ts9").unwrap();
            writeln!(fhir, "203\t{street}\t\\N\t02001\t\\N\t\\N\ts10").unwrap();
        }
    }
    let root = dir.path();
    fs::write(root.join("stage"), stage).unwrap();
    fs::write(root.join("sources"), sources).unwrap();
    fs::write(root.join("fhir"), fhir).unwrap();
    let output = Command::new(env!("CARGO_BIN_EXE_address_corroboration_score"))
        .current_dir(root)
        .args([
            "--stage",
            "stage",
            "--fhir",
            "fhir",
            "--fhir-sources",
            "sources",
            "--scores-out",
            "scores",
            "--work-dir",
            "work",
            "--recent-cutoff",
            "2024-12-17",
            "--stale-primary-cutoff",
            "2021-12-17",
            "--shards",
            "1",
            "--sample-mod",
            "100",
        ])
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let text = fs::read_to_string(root.join("scores")).unwrap();
    let rows: HashMap<_, Vec<_>> = text
        .lines()
        .map(|line| {
            let cols: Vec<_> = line.split('\t').collect();
            (cols[0].to_string(), cols)
        })
        .collect();
    assert!(rows["201_aa"][12].contains("\"_anchored\":0"));
    assert!(rows["201_aa"][12].contains("\"_complete_debit\":1"));
    assert!(rows["201_aa"][10].parse::<i16>().unwrap() < 45);
    assert!(rows["202_aa"][12].contains("\"_anchored\":1"));
    assert!(rows["203_b69"][10].parse::<i16>().unwrap() >= 45);
}

#[test]
fn v10_cli_saturated_guard_debit_and_cutoff_ordering() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let mut stage = String::new();
    let mut fhir = String::new();
    let mut sources = String::new();
    for i in 1..=18 {
        writeln!(
            sources,
            "s{i}\tPlan {i}\thttps://plan{i}.example.org/fhir\t2026-01-01\tt"
        )
        .unwrap();
    }
    // NPI 301:
    // - Building A (primary, anchored): 17 payers (s2..s18) -> best_guard_wo_p(s1) saturates at +15.0.
    // - Building B (practice, mask=0, Ste 1): s1 matches exact address_key (fanout=1 -> pos_logit ≈ 1.638
    //   > BEST_OFFICE_MARGIN = 1.5), while s2..s17 are unitless building-only matches (no suite conflict,
    //   so exact_payers = 1 and removing s1 leaves exact_payers_wo_p = 0 -> escape_loo = false).
    //   unclipped_guard_logit > 17.0, so removing s1 leaves ~15.5+ (clamped still 15.0 >= 15.0 - 1.5) and
    //   margin_transition_loo_debit must NOT fire (passing clipped guard_logit=15.0 would falsely drop to
    //   15.0 - 1.638 = 13.36 < 13.5 and inflate s1's serialized debit to ~15.24).
    writeln!(stage, "301_a\t301\t100 Alpha St\t\\N\t02001\t\\N\t00000000-0000-0000-0000-000000000301\tprimary\t1\t2025-06-01\tBB\t40.4\t-73.5\tstreet\tindividual\t2025-06-01").unwrap();
    writeln!(stage, "301_b\t301\t200 Beta St\tSte 1\t02001\t\\N\t00000000-0000-0000-0000-000000000302\tpractice\t0\t\\N\tBB\t40.401\t-73.501\tstreet\tindividual\t2025-06-01").unwrap();
    for i in 2..=18 {
        writeln!(
            fhir,
            "301\t100 Alpha St\t\\N\t02001\t\\N\t00000000-0000-0000-0000-000000000301\ts{i}"
        )
        .unwrap();
    }
    writeln!(
        fhir,
        "301\t200 Beta St\tSte 1\t02001\t\\N\t00000000-0000-0000-0000-000000000302\ts1"
    )
    .unwrap();
    for i in 2..=17 {
        writeln!(
            fhir,
            "301\t200 Beta St\t\\N\t02001\t\\N\t00000000-0000-0000-0000-000000000399\ts{i}"
        )
        .unwrap();
    }
    // Calibrate s1 on 60 sampled anchor NPIs (npi % 100 == 0) with 1 CMS Doctors office
    // (mask=4, practice — avoids NPPES echo dampening) and 4 unconfirmed sites so EM fits
    // llr_pos(s1) > 1.8 (> BEST_OFFICE_MARGIN = 1.5).
    for k in 10..70 {
        let n = k * 100;
        let good_st = format!("{n} Good Ave");
        let good_ak = format!("00000000-0000-0000-0001-{n:012}");
        writeln!(stage, "{n}_g\t{n}\t{good_st}\t\\N\t02001\t\\N\t{good_ak}\tpractice\t4\t\\N\tBB\t40.4\t-73.5\tstreet\tindividual\t\\N").unwrap();
        for b in 0..4 {
            let bad_st = format!("{n} Stale {b} Ave");
            let bad_ak = format!("00000000-0000-0000-001{b}-{n:012}");
            writeln!(stage, "{n}_b{b}\t{n}\t{bad_st}\t\\N\t02001\t\\N\t{bad_ak}\tpractice\t0\t\\N\tBB\t40.4\t-73.5\tstreet\tindividual\t\\N").unwrap();
            writeln!(fhir, "{n}\t{bad_st}\t\\N\t02001\t\\N\t{bad_ak}\ts18").unwrap();
        }
        writeln!(fhir, "{n}\t{good_st}\t\\N\t02001\t\\N\t{good_ak}\ts1").unwrap();
    }
    fs::write(root.join("stage"), stage).unwrap();
    fs::write(root.join("sources"), sources).unwrap();
    fs::write(root.join("fhir"), fhir).unwrap();

    // Inverted cutoff must fail closed.
    let bad = Command::new(env!("CARGO_BIN_EXE_address_corroboration_score"))
        .current_dir(root)
        .args([
            "--stage",
            "stage",
            "--fhir",
            "fhir",
            "--fhir-sources",
            "sources",
            "--scores-out",
            "scores_bad",
            "--work-dir",
            "work_bad",
            "--recent-cutoff",
            "2024-12-17",
            "--stale-primary-cutoff",
            "2024-12-17",
            "--shards",
            "1",
        ])
        .output()
        .unwrap();
    assert!(!bad.status.success());
    assert!(String::from_utf8_lossy(&bad.stderr).contains("must be earlier than"));

    let ok = Command::new(env!("CARGO_BIN_EXE_address_corroboration_score"))
        .current_dir(root)
        .args([
            "--stage",
            "stage",
            "--fhir",
            "fhir",
            "--fhir-sources",
            "sources",
            "--scores-out",
            "scores",
            "--work-dir",
            "work",
            "--recent-cutoff",
            "2024-12-17",
            "--stale-primary-cutoff",
            "2021-12-17",
            "--shards",
            "1",
            "--sample-mod",
            "100",
        ])
        .output()
        .unwrap();
    assert!(
        ok.status.success(),
        "{}",
        String::from_utf8_lossy(&ok.stderr)
    );
    let text = fs::read_to_string(root.join("scores")).unwrap();
    let row_b: Vec<_> = text
        .lines()
        .map(|l| l.split('\t').collect::<Vec<_>>())
        .find(|cols| cols[0] == "301_b")
        .expect("301_b row");
    let score_b = row_b[10].parse::<i16>().unwrap();
    assert!(
        score_b >= 95,
        "expected strong V11 GLS score on 17/18-payer office, got {score_b}"
    );
    // Parse s1's serialized LOO debit from payer_positive_logits JSON (column 12).
    let logits_json = row_b[12];
    assert!(
        logits_json.contains("\"_complete_debit\":1"),
        "missing _complete_debit flag in {logits_json}"
    );
    let marker = "\"HOST:plan1.example.org\":";
    let start = logits_json.find(marker).expect("plan1 debit in json") + marker.len();
    let val_str = logits_json[start..]
        .split([',', '}'])
        .next()
        .expect("numeric value");
    let debit: f64 = val_str.parse().expect("valid f64 debit");
    assert!(
        debit > 0.05 && debit < 1.5,
        "expected bounded V11 GLS Sherman-Morrison debit among 18 active sources, got {debit} in {logits_json}"
    );
}

#[test]
fn v13_cli_stats_emit_scoring_version_13_echo_families_and_subset_clone_collapse() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let mut stage = String::new();
    let mut fhir = String::new();
    let mut sources = String::new();
    for (sid, org, host) in [
        ("s_big", "Big Plan", "https://big.example.org/fhir"),
        ("s_sub", "Sub Plan", "https://sub.example.org/fhir"),
        ("s_fam_a", "Echo A", "https://echoa.example.org/fhir"),
        ("s_fam_b", "Echo B", "https://echob.example.org/fhir"),
        ("s_ind", "Indep Plan", "https://indep.example.org/fhir"),
    ] {
        writeln!(sources, "{sid}\t{org}\t{host}\t2026-01-01\tt").unwrap();
    }
    // 60 sampled NPIs (npi % 1 == 0): each has 1 anchored primary + 1 unanchored non-anchor site.
    // s_sub is a 25/60 exact subset clone of s_big on non-anchor sites -> subset-collapsed into s_big.
    // s_fam_a and s_fam_b share 45 identical non-anchor sites -> merged into one echo family.
    for n in 1..=60u64 {
        let pri_st = format!("{n} Primary St");
        let sec_st = format!("{n} Secondary Ave");
        let alt_st = format!("{n} Alt Blvd");
        writeln!(stage, "{n}_p\t{n}\t{pri_st}\t\\N\t02001\t\\N\t00000000-0000-0000-0001-{n:012}\tprimary\t5\t2025-01-01\tBB\t40.4\t-73.5\tstreet\tindividual\t2025-01-01").unwrap();
        writeln!(stage, "{n}_s\t{n}\t{sec_st}\t\\N\t02001\t\\N\t00000000-0000-0000-0002-{n:012}\tpractice\t0\t\\N\tBB\t40.41\t-73.51\tstreet\tindividual\t2025-01-01").unwrap();
        writeln!(stage, "{n}_a\t{n}\t{alt_st}\t\\N\t02001\t\\N\t00000000-0000-0000-0003-{n:012}\tpractice\t0\t\\N\tBB\t40.42\t-73.52\tstreet\tindividual\t2025-01-01").unwrap();
        for sid in ["s_big", "s_fam_a", "s_fam_b", "s_ind"] {
            writeln!(fhir, "{n}\t{pri_st}\t\\N\t02001\t\\N\t\\N\t{sid}").unwrap();
        }
        writeln!(fhir, "{n}\t{sec_st}\t\\N\t02001\t\\N\t\\N\ts_big").unwrap();
        if n <= 25 {
            writeln!(fhir, "{n}\t{pri_st}\t\\N\t02001\t\\N\t\\N\ts_sub").unwrap();
            writeln!(fhir, "{n}\t{sec_st}\t\\N\t02001\t\\N\t\\N\ts_sub").unwrap();
        }
        if n <= 45 {
            writeln!(fhir, "{n}\t{alt_st}\t\\N\t02001\t\\N\t\\N\ts_fam_a").unwrap();
            writeln!(fhir, "{n}\t{alt_st}\t\\N\t02001\t\\N\t\\N\ts_fam_b").unwrap();
        }
    }
    // Give s_fam_a and s_fam_b distinct regional non-anchor footprints on disjoint NPIs (61..85 and 86..110)
    // so global Jaccard (45/95 = 0.47 < 0.60) and containment (45/70 = 0.64 < 0.94) keep them distinct
    // from clones, while shared-NPI Ochiai on n=1..45 is 1.00 >= 0.85 -> echo family {echoa, echob}.
    for n in 61..=85u64 {
        let extra = format!("{n} ExtraA Rd");
        writeln!(stage, "{n}_ea\t{n}\t{extra}\t\\N\t02001\t\\N\t\\N\tpractice\t0\t\\N\tBB\t40.43\t-73.53\tstreet\tindividual\t2025-01-01").unwrap();
        writeln!(fhir, "{n}\t{extra}\t\\N\t02001\t\\N\t\\N\ts_fam_a").unwrap();
    }
    for n in 86..=110u64 {
        let extra = format!("{n} ExtraB Rd");
        writeln!(stage, "{n}_eb\t{n}\t{extra}\t\\N\t02001\t\\N\t\\N\tpractice\t0\t\\N\tBB\t40.44\t-73.54\tstreet\tindividual\t2025-01-01").unwrap();
        writeln!(fhir, "{n}\t{extra}\t\\N\t02001\t\\N\t\\N\ts_fam_b").unwrap();
    }
    fs::write(root.join("stage"), stage).unwrap();
    fs::write(root.join("sources"), sources).unwrap();
    fs::write(root.join("fhir"), fhir).unwrap();
    let ok = Command::new(env!("CARGO_BIN_EXE_address_corroboration_score"))
        .current_dir(root)
        .args([
            "--stage",
            "stage",
            "--fhir",
            "fhir",
            "--fhir-sources",
            "sources",
            "--scores-out",
            "scores",
            "--stats-out",
            "stats.json",
            "--work-dir",
            "work",
            "--shards",
            "2",
            "--sample-mod",
            "1",
        ])
        .output()
        .unwrap();
    assert!(
        ok.status.success(),
        "{}",
        String::from_utf8_lossy(&ok.stderr)
    );
    let stats: serde_json::Value =
        serde_json::from_str(&fs::read_to_string(root.join("stats.json")).unwrap()).unwrap();
    assert_eq!(stats["scoring_version"], 14);
    let merges = stats["clone_merges"].as_array().unwrap();
    assert!(
        merges.iter().any(|m| {
            m["source_parent"] == "HOST:sub.example.org"
                && m["merged_into"] == "HOST:big.example.org"
        }),
        "expected subset clone merge sub -> big, got {merges:?}"
    );
    let fams = stats["echo_families"].as_array().unwrap();
    assert!(
        fams.iter().any(|grp| {
            let members: Vec<&str> = grp
                .as_array()
                .unwrap()
                .iter()
                .filter_map(|v| v.as_str())
                .collect();
            members.contains(&"HOST:echoa.example.org")
                && members.contains(&"HOST:echob.example.org")
        }),
        "expected echo family {{echoa, echob}}, got {fams:?}"
    );
    let mut fam_by_parent = std::collections::HashMap::new();
    for src in stats["sources"].as_array().unwrap() {
        let fam = src["high_rho_peers"]["_family"]
            .as_str()
            .filter(|s| !s.is_empty())
            .unwrap_or_else(|| panic!("expected _family metadata on every V11 source row: {src}"));
        fam_by_parent.insert(src["parent_key"].as_str().unwrap(), fam);
    }
    let echo_fam = fam_by_parent["HOST:echoa.example.org"];
    assert_eq!(fam_by_parent["HOST:echob.example.org"], echo_fam);
    assert_ne!(fam_by_parent["HOST:indep.example.org"], echo_fam);
}

#[test]
fn v13_cli_revokes_distant_stale_cms_doctors_and_protects_telehealth() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let mut stage = String::new();
    let mut fhir = String::new();
    let mut sources = String::new();
    for (sid, org, host) in [
        ("s1", "Plan One", "https://one.example.org/fhir"),
        ("s2", "Plan Two", "https://two.example.org/fhir"),
        ("s3", "Plan Three", "https://three.example.org/fhir"),
        ("s4", "Plan Four", "https://four.example.org/fhir"),
        ("s5", "Plan Noise", "https://noise.example.org/fhir"),
    ] {
        writeln!(sources, "{sid}\t{org}\t{host}\t2026-01-01\tt").unwrap();
    }
    // Seed 20 calibration NPIs so EM learns clean high sensitivity for s1..s4.
    for n in 1..=20u64 {
        let pri_st = format!("{n} Calibration Way");
        let noise_st = format!("{n} Old Noise Rd");
        writeln!(
            stage,
            "cal_{n}_p\t{n}\t{pri_st}\t\\N\t78701\t\\N\t00000000-0000-0000-0003-{n:012}\tprimary\t5\t2025-01-01\tTX\t30.26\t-97.74\tstreet\tindividual\t2025-01-01"
        )
        .unwrap();
        writeln!(
            stage,
            "cal_{n}_n\t{n}\t{noise_st}\t\\N\t78701\t\\N\t00000000-0000-0000-0004-{n:012}\tpractice\t0\t\\N\tTX\t30.27\t-97.75\tstreet\tindividual\t2025-01-01"
        )
        .unwrap();
        for sid in ["s1", "s2", "s3", "s4"] {
            writeln!(fhir, "{n}\t{pri_st}\t\\N\t78701\t\\N\t\\N\t{sid}").unwrap();
        }
        writeln!(fhir, "{n}\t{noise_st}\t\\N\t78701\t\\N\t\\N\ts5").unwrap();
    }
    // NPI 1001: recently relocated clinician (TX primary + TX license, <=6m update, stale NY cms_doctors >1500mi away).
    // NPI 1002: identical setup EXCEPT telehealth psychiatry taxonomy (is_telehealth_spec=t) -> must NOT revoke NY cms_doctors.
    for npi in [1001u64, 1002u64] {
        writeln!(
            stage,
            "{npi}_pri\t{npi}\t100 Congress Ave\t\\N\t78701\t\\N\t00000000-0000-0000-0001-{npi:012}\tprimary\t1\t2026-08-01\tTX\t30.2672\t-97.7431\tstreet\tindividual\t2026-08-01"
        )
        .unwrap();
        writeln!(
            stage,
            "{npi}_doc\t{npi}\t500 Fifth Ave\t\\N\t10110\t\\N\t00000000-0000-0000-0002-{npi:012}\tpractice\t4\t2021-01-01\tNY\t40.7536\t-73.9832\tstreet\tindividual\t2026-08-01"
        )
        .unwrap();
        for sid in ["s1", "s2"] {
            writeln!(fhir, "{npi}\t100 Congress Ave\t\\N\t78701\t\\N\t\\N\t{sid}").unwrap();
        }
        for sid in ["s3", "s4"] {
            writeln!(fhir, "{npi}\t500 Fifth Ave\t\\N\t10110\t\\N\t\\N\t{sid}").unwrap();
        }
    }
    let tax = "1001\tf\tTX\n1002\tt\tTX\n";
    fs::write(root.join("stage"), stage).unwrap();
    fs::write(root.join("sources"), sources).unwrap();
    fs::write(root.join("fhir"), fhir).unwrap();
    fs::write(root.join("tax"), tax).unwrap();

    let ok = Command::new(env!("CARGO_BIN_EXE_address_corroboration_score"))
        .current_dir(root)
        .args([
            "--stage",
            "stage",
            "--fhir",
            "fhir",
            "--fhir-sources",
            "sources",
            "--npi-taxonomy",
            "tax",
            "--recent-cutoff",
            "2024-10-01",
            "--stale-primary-cutoff",
            "2021-10-01",
            "--recent-12m-cutoff",
            "2025-10-01",
            "--recent-6m-cutoff",
            "2026-04-01",
            "--scores-out",
            "scores",
            "--work-dir",
            "work",
            "--shards",
            "2",
            "--sample-mod",
            "1",
        ])
        .output()
        .unwrap();
    assert!(
        ok.status.success(),
        "{}",
        String::from_utf8_lossy(&ok.stderr)
    );

    let scores_txt = fs::read_to_string(root.join("scores")).unwrap();
    let mut by_lk = std::collections::HashMap::new();
    for line in scores_txt.lines() {
        let cols: Vec<&str> = line.split('\t').collect();
        by_lk.insert(
            cols[0].to_owned(),
            (
                cols[10].parse::<i16>().unwrap(),
                serde_json::from_str::<serde_json::Value>(cols[12]).unwrap(),
            ),
        );
    }
    let (sc_1001_doc, json_1001_doc) = &by_lk["1001_doc"];
    let (sc_1002_doc, json_1002_doc) = &by_lk["1002_doc"];
    assert_eq!(
        json_1001_doc["_anchored"], 0,
        "revoked cms_doctors must emit _anchored: 0"
    );
    assert_eq!(
        json_1002_doc["_anchored"], 1,
        "telehealth specialist must keep cms_doctors _anchored: 1"
    );
    assert!(
        *sc_1001_doc < 45 && *sc_1002_doc >= 45,
        "expected relocated non-telehealth stale doc < 45 (got {sc_1001_doc}) and telehealth doc >= 45 (got {sc_1002_doc})"
    );
}

#[test]
fn stats_in_pinned_mode_matches_fitted_run_and_handles_trimming_and_empty_stats() {
    let proto = Command::new(env!("CARGO_BIN_EXE_address_corroboration_score"))
        .arg("--protocol-version")
        .output()
        .unwrap();
    assert!(proto.status.success());
    assert_eq!(
        String::from_utf8(proto.stdout).unwrap(),
        "address-corroboration/10\n"
    );

    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let mut stage = String::new();
    let mut fhir = String::new();
    let mut mrf = String::new();
    let sources = concat!(
        "s1\tPlan One\thttps://one.example.org/fhir\t2026-01-01\tt\n",
        "s2\tPlan Two\thttps://two.example.org/fhir\t2026-01-01\tt\n",
        "s3\tPlan Three\thttps://three.example.org/fhir\t2026-01-01\tt\n",
        "esc\\\\good\tEsc Good\thttps://escgood.example.org/fhir\t2026-01-01\tt\n",
        "esc\\\\bad\tEsc Bad\thttps://escbad.example.org/fhir\t2026-01-01\tf\n",
    );
    for n in 1..=20u64 {
        writeln!(
            stage,
            "c_{n}\t{n}\t{n} Alpha Way\t\\N\t78701\t\\N\t00000000-0000-0000-0010-{n:012}\tprimary\t5\t2025-01-01\tTX\t30.26\t-97.74\tstreet\tindividual\t2025-01-01"
        )
        .unwrap();
        for sid in ["s1", "s2", "s3"] {
            writeln!(fhir, "{n}\t{n} Alpha Way\t\\N\t78701\t\\N\t\\N\t{sid}").unwrap();
        }
    }
    // Partial spotlight NPI 5001: whitespace-only MRF issuer_name must trim and fall back to issuer_id ('123' -> ORG:123).
    writeln!(
        stage,
        "sp_5001\t5001\t100 Congress Ave\t\\N\t78701\t\\N\t00000000-0000-0000-0020-000000005001\tpractice\t0\t\\N\tTX\t30.26\t-97.74\tstreet\tindividual\t2025-01-01"
    )
    .unwrap();
    writeln!(fhir, "5001\t100 Congress Ave\t\\N\t78701\t\\N\t\\N\ts1").unwrap();
    writeln!(
        fhir,
        "5001\t100 Congress Ave\t\\N\t78701\t\\N\t\\N\tesc\\\\good"
    )
    .unwrap();
    writeln!(
        fhir,
        "5001\t100 Congress Ave\t\\N\t78701\t\\N\t\\N\tesc\\\\bad"
    )
    .unwrap();
    writeln!(
        mrf,
        "5001\t100 Congress Ave\t\\N\t78701\t00000000-0000-0000-0020-000000005001\t123\t   \t\\N"
    )
    .unwrap();
    // Tab-only issuer_name does NOT get stripped by SQL 1-arg BTRIM(), so it stays non-empty and yields ORG:UNKNOWN.
    writeln!(
        mrf,
        "5001\t100 Congress Ave\t\\N\t78701\t00000000-0000-0000-0020-000000005001\t777\t\\t\t\\N"
    )
    .unwrap();

    fs::write(root.join("stage"), &stage).unwrap();
    fs::write(root.join("sources"), sources).unwrap();
    fs::write(root.join("fhir"), &fhir).unwrap();
    fs::write(root.join("mrf"), &mrf).unwrap();

    // 1. Fitted full run.
    let full = Command::new(env!("CARGO_BIN_EXE_address_corroboration_score"))
        .current_dir(root)
        .args([
            "--stage",
            "stage",
            "--fhir",
            "fhir",
            "--fhir-sources",
            "sources",
            "--mrf",
            "mrf",
            "--recent-cutoff",
            "2024-10-01",
            "--scores-out",
            "scores_full",
            "--stats-out",
            "stats_full.json",
            "--work-dir",
            "work_full",
            "--shards",
            "2",
            "--sample-mod",
            "1",
        ])
        .output()
        .unwrap();
    assert!(
        full.status.success(),
        "{}",
        String::from_utf8_lossy(&full.stderr)
    );
    let full_report: serde_json::Value =
        serde_json::from_str(&fs::read_to_string(root.join("stats_full.json")).unwrap()).unwrap();
    assert_eq!(full_report["calibration_mode"], "fitted");

    // Verify whitespace-only MRF issuer_name resolved to ORG:123 (not ORG:UNKNOWN).
    let full_scores = fs::read_to_string(root.join("scores_full")).unwrap();
    let sp_full_line = full_scores
        .lines()
        .find(|l| l.starts_with("sp_5001\t"))
        .expect("sp_5001 row");
    assert!(
        sp_full_line.contains("\"ORG:123\""),
        "expected space-trimmed issuer_id ORG:123 in logits, got {sp_full_line}"
    );
    assert!(
        sp_full_line.contains("\"ORG:UNKNOWN\""),
        "expected tab-only issuer_name to resolve to ORG:UNKNOWN (not ORG:777), got {sp_full_line}"
    );
    assert!(
        !sp_full_line.contains("\"ORG:777\""),
        "tab-only issuer_name must not fall back to ORG:777, got {sp_full_line}"
    );
    assert!(
        sp_full_line.contains("\"HOST:escgood.example.org\""),
        "expected COPY-escaped eligible FHIR source in logits, got {sp_full_line}"
    );
    assert!(
        !sp_full_line.contains("escbad") && !sp_full_line.contains("ESC_BAD"),
        "expected COPY-escaped ineligible FHIR source to be excluded, got {sp_full_line}"
    );

    // 2. Convert fitted stats to DB snapshot JSON + add a calibration-only clone target/family absent from partial TSV.
    let mut snapshot_entries: Vec<serde_json::Value> = full_report["sources"]
        .as_array()
        .unwrap()
        .iter()
        .map(|s| {
            let cov = s["covered_states"].as_array().map(|arr| {
                format!(
                    "{{{}}}",
                    arr.iter()
                        .map(|v| v.as_str().unwrap())
                        .collect::<Vec<_>>()
                        .join(",")
                )
            });
            serde_json::json!({
                "channel": s["channel"],
                "parent_key": s["parent_key"],
                "n_npis": s["n_npis"],
                "llr_pos": s["llr_pos"],
                "llr_neg": s["llr_neg"],
                "sensitivity_p": s["p"],
                "false_positive_q": s["q"],
                "scoring_version": 14,
                "canonical_parent_key": null,
                "covered_states": cov,
                "high_rho_peers": s["high_rho_peers"],
                "source_avg_other_families": s["source_avg_other_families"],
            })
        })
        .collect();
    snapshot_entries.push(serde_json::json!({
        "channel": "f",
        "parent_key": "ORG:ABSENT_ROOT",
        "n_npis": 200,
        "llr_pos": 2.0,
        "llr_neg": -0.5,
        "scoring_version": 14,
        "canonical_parent_key": null,
        "covered_states": "{CA}",
        "high_rho_peers": {"_family": "ORG:ABSENT_FAMILY"}
    }));
    fs::write(
        root.join("stats_in.json"),
        serde_json::to_string(&snapshot_entries).unwrap(),
    )
    .unwrap();

    // 3. Pinned run on partial subset (NPI 5001 only) with extreme sample_mod/em_iters to prove no fitting occurs.
    fs::write(
        root.join("stage_partial"),
        "sp_5001\t5001\t100 Congress Ave\t\\N\t78701\t\\N\t00000000-0000-0000-0020-000000005001\tpractice\t0\t\\N\tTX\t30.26\t-97.74\tstreet\tindividual\t2025-01-01\n",
    )
    .unwrap();
    fs::write(
        root.join("fhir_partial"),
        "5001\t100 Congress Ave\t\\N\t78701\t\\N\t\\N\ts1\n5001\t100 Congress Ave\t\\N\t78701\t\\N\t\\N\tesc\\\\good\n5001\t100 Congress Ave\t\\N\t78701\t\\N\t\\N\tesc\\\\bad\n",
    )
    .unwrap();
    let pinned = Command::new(env!("CARGO_BIN_EXE_address_corroboration_score"))
        .current_dir(root)
        .args([
            "--stage",
            "stage_partial",
            "--fhir",
            "fhir_partial",
            "--fhir-sources",
            "sources",
            "--mrf",
            "mrf",
            "--recent-cutoff",
            "2024-10-01",
            "--scores-out",
            "scores_pinned",
            "--stats-out",
            "stats_pinned.json",
            "--stats-in",
            "stats_in.json",
            "--work-dir",
            "work_pinned",
            "--shards",
            "4",
            "--sample-mod",
            "99999",
            "--em-iters",
            "1",
        ])
        .output()
        .unwrap();
    assert!(
        pinned.status.success(),
        "{}",
        String::from_utf8_lossy(&pinned.stderr)
    );
    let pinned_report: serde_json::Value =
        serde_json::from_str(&fs::read_to_string(root.join("stats_pinned.json")).unwrap()).unwrap();
    assert_eq!(pinned_report["calibration_mode"], "pinned");
    assert_eq!(pinned_report["sources"].as_array().unwrap().len(), 0);
    assert_eq!(pinned_report["clone_merges"].as_array().unwrap().len(), 0);
    assert_eq!(pinned_report["total_stage_rows"], 1);
    let sp_pinned_line = fs::read_to_string(root.join("scores_pinned"))
        .unwrap()
        .trim_end()
        .to_owned();
    assert_eq!(sp_pinned_line, sp_full_line);

    // 4. Empty [] stats_in succeeds with defaults and pinned mode.
    fs::write(root.join("stats_empty.json"), "[]").unwrap();
    let empty = Command::new(env!("CARGO_BIN_EXE_address_corroboration_score"))
        .current_dir(root)
        .args([
            "--stage",
            "stage_partial",
            "--fhir",
            "fhir_partial",
            "--fhir-sources",
            "sources",
            "--recent-cutoff",
            "2024-10-01",
            "--scores-out",
            "scores_empty",
            "--stats-out",
            "stats_empty_out.json",
            "--stats-in",
            "stats_empty.json",
            "--work-dir",
            "work_empty",
            "--shards",
            "2",
        ])
        .output()
        .unwrap();
    assert!(
        empty.status.success(),
        "{}",
        String::from_utf8_lossy(&empty.stderr)
    );
    let empty_report: serde_json::Value =
        serde_json::from_str(&fs::read_to_string(root.join("stats_empty_out.json")).unwrap())
            .unwrap();
    assert_eq!(empty_report["calibration_mode"], "pinned");

    // 5. Invalid stats_in exits non-zero.
    fs::write(
        root.join("stats_bad.json"),
        r#"[{"channel":"f","parent_key":"A","scoring_version":12,"high_rho_peers":{"_family":"A"}}]"#,
    )
    .unwrap();
    let bad = Command::new(env!("CARGO_BIN_EXE_address_corroboration_score"))
        .current_dir(root)
        .args([
            "--stage",
            "stage_partial",
            "--scores-out",
            "scores_bad",
            "--stats-in",
            "stats_bad.json",
            "--work-dir",
            "work_bad",
        ])
        .output()
        .unwrap();
    assert!(!bad.status.success());

    // 6. Output aliasing --stats-in (same path, hardlink, generated shard score, or scratch shard) is rejected untouched.
    let original_bytes = fs::read(root.join("stats_in.json")).unwrap();
    let hardlink_out = root.join("stats_hardlink.json");
    fs::hard_link(root.join("stats_in.json"), &hardlink_out).unwrap();
    let shard_scores_dir = root.join("alias_scores_dir");
    fs::create_dir_all(&shard_scores_dir).unwrap();
    fs::hard_link(
        root.join("stats_in.json"),
        shard_scores_dir.join("scores_000.tsv"),
    )
    .unwrap();
    let shard_work_dir = root.join("alias_work_dir");
    fs::create_dir_all(&shard_work_dir).unwrap();
    fs::hard_link(
        root.join("stats_in.json"),
        shard_work_dir.join("stage_000.bin"),
    )
    .unwrap();
    for bad_args in [
        vec![
            "--stage",
            "stage_partial",
            "--scores-out",
            "scores_alias",
            "--stats-in",
            "stats_in.json",
            "--stats-out",
            "./stats_in.json",
            "--work-dir",
            "work_alias_1",
        ],
        vec![
            "--stage",
            "stage_partial",
            "--scores-out",
            "scores_alias",
            "--stats-in",
            "stats_in.json",
            "--stats-out",
            "stats_hardlink.json",
            "--work-dir",
            "work_alias_2",
        ],
        vec![
            "--stage",
            "stage_partial",
            "--scores-shards-dir",
            "alias_scores_dir",
            "--stats-in",
            "stats_in.json",
            "--shards",
            "2",
            "--work-dir",
            "work_alias_3",
        ],
        vec![
            "--stage",
            "stage_partial",
            "--scores-out",
            "scores_alias",
            "--stats-in",
            "stats_in.json",
            "--shards",
            "2",
            "--work-dir",
            "alias_work_dir",
        ],
        vec![
            "--stage",
            "stage_partial",
            "--scores-shards-dir",
            "new_missing_shards",
            "--stats-in",
            "stats_in.json",
            "--stats-out",
            "new_missing_shards/../stats_in.json",
            "--shards",
            "2",
            "--work-dir",
            "work_alias_4",
        ],
    ] {
        let alias_err = Command::new(env!("CARGO_BIN_EXE_address_corroboration_score"))
            .current_dir(root)
            .args(&bad_args)
            .output()
            .unwrap();
        assert!(
            !alias_err.status.success(),
            "expected aliasing failure for {bad_args:?}"
        );
        let stderr = String::from_utf8_lossy(&alias_err.stderr);
        assert!(
            stderr.contains("must not alias --stats-in"),
            "expected explicit aliasing error for {bad_args:?}, got: {stderr}"
        );
        assert_eq!(
            fs::read(root.join("stats_in.json")).unwrap(),
            original_bytes
        );
    }
}

#[test]
fn v14_cli_route_a_route_b_replicated_roster_small_em_and_captive_pinning() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let mut stage = String::new();
    let mut fhir = String::new();
    let sources = concat!(
        "src_capt\tCaptive System\thttps://captive-sys.example/fhir\t2026-01-01\tt\tf\n",
        "src_dpc\tClosed Clinic\thttps://closed-clinic.example/fhir\t2026-01-01\tt\tt\n",
        "src_open_hs\tOpen Health System\thttps://open-hs.example/fhir\t2026-01-01\tt\tt\n",
        "src_p1\tOpen Plan One\thttps://open1.example/fhir\t2026-01-01\tt\tf\n",
        "src_p2\tOpen Plan Two\thttps://open2.example/fhir\t2026-01-01\tt\tf\n",
        "src_p3\tOpen Plan Three\thttps://open3.example/fhir\t2026-01-01\tt\tf\n",
    );

    // 1. Multi-clinic state CA: 30 NPIs at captive hospital building (100 Captive Blvd) + 120 other CA clinics
    //    so n=30, n*4 <= U_fs (150), enrichment >= 3.0 -> Route B discovers 100|CAPTIVE|90001 for captive-sys.example.
    //    Also place an unanchored HQ dump (999 HQ Dump Ave) listing 30 NPIs without anchors -> must be rejected.
    //    Also place a replicated-roster building (888 Replica Way) anchored for 10 NPIs that ALSO list 15 other CA clinics
    //    each with the same anchored building -> distinct-NPI U_fs keeps enrichment <= 1.0 -> must be rejected!
    for n in 1..=30u64 {
        let mask = if n <= 12 { 5 } else { 0 };
        let typ = if n <= 12 { "primary" } else { "practice" };
        writeln!(
            stage,
            "cap_{n}\t{n}\t100 Captive Blvd\t\\N\t90001\t\\N\t00000000-0000-0000-0100-{n:012}\t{typ}\t{mask}\t2025-06-01\tCA\t34.05\t-118.25\tstreet\tindividual\t2025-06-01"
        ).unwrap();
        writeln!(
            fhir,
            "{n}\t100 Captive Blvd\t\\N\t90001\t\\N\t\\N\tsrc_capt"
        )
        .unwrap();
        // HQ dump: 30 NPIs listed by src_capt with 0 anchors.
        writeln!(
            stage,
            "hq_{n}\t{n}\t999 HQ Dump Ave\t\\N\t90002\t\\N\t00000000-0000-0000-0101-{n:012}\tpractice\t0\t\\N\tCA\t34.10\t-118.30\tstreet\tindividual\t2025-06-01"
        ).unwrap();
        writeln!(fhir, "{n}\t999 HQ Dump Ave\t\\N\t90002\t\\N\t\\N\tsrc_capt").unwrap();
        // Unanchored captive clinician n=15 also has 2 open plans at a separate stale office so V13 penalizes cap_15.
        if n == 15 {
            writeln!(
                stage,
                "cap_15_alt\t15\t500 Rival Rd\t\\N\t90003\t\\N\t00000000-0000-0000-0102-000000000015\tprimary\t5\t2020-01-01\tCA\t34.06\t-118.26\tstreet\tindividual\t2020-01-01"
            ).unwrap();
            for sid in ["src_p1", "src_p2", "src_p3"] {
                writeln!(fhir, "15\t500 Rival Rd\t\\N\t90003\t\\N\t\\N\t{sid}").unwrap();
            }
        }
    }
    // 120 other CA NPIs listed by src_capt at individual clinics so U_fs(capt, CA) >= 150.
    for n in 31..=150u64 {
        let st_addr = format!("{n} Branch Ave");
        writeln!(
            stage,
            "br_{n}\t{n}\t{st_addr}\t\\N\t90010\t\\N\t00000000-0000-0000-0103-{n:012}\tprimary\t5\t2025-06-01\tCA\t34.08\t-118.28\tstreet\tindividual\t2025-06-01"
        ).unwrap();
        writeln!(fhir, "{n}\t{st_addr}\t\\N\t90010\t\\N\t\\N\tsrc_capt").unwrap();
        // Add open plans on other clinics so open plans have high EM sensitivity too.
        if n <= 90 {
            for sid in ["src_p1", "src_p2", "src_p3"] {
                writeln!(fhir, "{n}\t{st_addr}\t\\N\t90010\t\\N\t\\N\t{sid}").unwrap();
            }
        }
    }
    // 2. Few-clinic state HI: 15 NPIs all at 200 Island Med Way (n=15, U_fs=15 -> dominant state guard).
    for n in 201..=215u64 {
        let mask = if n <= 205 { 5 } else { 0 };
        let typ = if n <= 205 { "primary" } else { "practice" };
        writeln!(
            stage,
            "hi_{n}\t{n}\t200 Island Med Way\t\\N\t96813\t\\N\t00000000-0000-0000-0104-{n:012}\t{typ}\t{mask}\t2025-06-01\tHI\t21.30\t-157.85\tstreet\tindividual\t2025-06-01"
        ).unwrap();
        writeln!(
            fhir,
            "{n}\t200 Island Med Way\t\\N\t96813\t\\N\t\\N\tsrc_capt"
        )
        .unwrap();
    }
    // 3. Replicated-roster attack in NY: 20 NPIs all anchored at 300 Replica St AND listed at 12 other buildings by src_p1.
    //    Because U_fs counts distinct NPIs (20), n*4 > U_fs AND anchored/A_pool = 10/20 = 0.50 < 0.70 -> rejected!
    for n in 301..=320u64 {
        let is_anc = n <= 310;
        let mask = if is_anc { 5 } else { 0 };
        let typ = if is_anc { "primary" } else { "practice" };
        writeln!(
            stage,
            "rep_{n}_main\t{n}\t300 Replica St\t\\N\t10001\t\\N\t00000000-0000-0000-0105-{n:012}\t{typ}\t{mask}\t2025-06-01\tNY\t40.75\t-73.99\tstreet\tindividual\t2025-06-01"
        ).unwrap();
        if is_anc {
            writeln!(fhir, "{n}\t300 Replica St\t\\N\t10001\t\\N\t\\N\tsrc_p1").unwrap();
        }
        // Only the 10 unanchored NPIs are ALSO listed at 300 Replica St by src_p1 while anchored NPIs n=311..320 are anchored there
        // without src_p1 listing them — wait: give n=311..320 anchor on 300 Replica St without src_p1, and give n=301..310 anchor + src_p1
        // so n_anchored=10, A_pool=20 -> n_anchored/A_pool = 0.50 < 0.70!
        if !is_anc {
            writeln!(
                stage,
                "rep_{n}_anc\t{n}\t300 Replica St\t\\N\t10001\t\\N\t00000000-0000-0000-0106-{n:012}\tprimary\t5\t2025-06-01\tNY\t40.75\t-73.99\tstreet\tindividual\t2025-06-01"
            ).unwrap();
        }
        for k in 1..=3u64 {
            let extra = format!("{n} Replica Aux {k} Rd");
            writeln!(
                stage,
                "rep_{n}_x{k}\t{n}\t{extra}\t\\N\t10001\t\\N\t00000000-0000-0000-01{k:02}-{n:012}\tpractice\t0\t\\N\tNY\t40.76\t-73.98\tstreet\tindividual\t2025-06-01"
            ).unwrap();
            writeln!(fhir, "{n}\t{extra}\t\\N\t10001\t\\N\t\\N\tsrc_p1").unwrap();
        }
    }
    // 4. Route A first-party DPC clinic (src_dpc, 15 NPIs with NO multiples of 10 so Pass 1B fits it with sample_mod=10!)
    //    vs Open Health System (src_open_hs, 15 NPIs co-listed with 3 open plans -> source_avg_other_families >= 1.10).
    for k in 0..15u64 {
        let n_dpc = 4001 + k * 10; // npi % 10 == 1 -> never in base sample!
        let addr_dpc = format!("{n_dpc} Direct Care Ln");
        let mask = if k < 10 { 5 } else { 0 };
        let typ = if k < 10 { "primary" } else { "practice" };
        writeln!(
            stage,
            "dpc_{n_dpc}\t{n_dpc}\t{addr_dpc}\t\\N\t73102\t\\N\t00000000-0000-0000-0200-{n_dpc:012}\t{typ}\t{mask}\t2025-06-01\tOK\t35.46\t-97.51\tstreet\tindividual\t2025-06-01"
        ).unwrap();
        writeln!(fhir, "{n_dpc}\t{addr_dpc}\t\\N\t73102\t\\N\t\\N\tsrc_dpc").unwrap();

        let n_ohs = 5001 + k * 10;
        let addr_ohs = format!("{n_ohs} Open System Way");
        writeln!(
            stage,
            "ohs_{n_ohs}\t{n_ohs}\t{addr_ohs}\t\\N\t48202\t\\N\t00000000-0000-0000-0201-{n_ohs:012}\t{typ}\t{mask}\t2025-06-01\tMI\t42.36\t-83.07\tstreet\tindividual\t2025-06-01"
        ).unwrap();
        for sid in ["src_open_hs", "src_p1", "src_p2", "src_p3"] {
            writeln!(fhir, "{n_ohs}\t{addr_ohs}\t\\N\t48202\t\\N\t\\N\t{sid}").unwrap();
        }
    }

    fs::write(root.join("stage"), &stage).unwrap();
    fs::write(root.join("sources"), sources).unwrap();
    fs::write(root.join("fhir"), &fhir).unwrap();

    // Run fitted full scoring with sample_mod=10 to exercise Pass 1B small-source calibration + Pass 1C Route B.
    let full = Command::new(env!("CARGO_BIN_EXE_address_corroboration_score"))
        .current_dir(root)
        .args([
            "--stage",
            "stage",
            "--fhir",
            "fhir",
            "--fhir-sources",
            "sources",
            "--recent-cutoff",
            "2024-10-01",
            "--scores-out",
            "scores_full",
            "--stats-out",
            "stats_full.json",
            "--work-dir",
            "work_full",
            "--shards",
            "2",
            "--sample-mod",
            "10",
        ])
        .output()
        .unwrap();
    assert!(
        full.status.success(),
        "{}",
        String::from_utf8_lossy(&full.stderr)
    );
    let report: serde_json::Value =
        serde_json::from_str(&fs::read_to_string(root.join("stats_full.json")).unwrap()).unwrap();
    assert_eq!(report["scoring_version"], 14);
    let sources_arr = report["sources"].as_array().unwrap();
    let dpc_stat = sources_arr
        .iter()
        .find(|s| s["parent_key"] == "HOST:closed-clinic.example")
        .expect("small-source Pass 1B must fit unsampled DPC source");
    assert_eq!(dpc_stat["n_npis"], 15);
    assert!(
        dpc_stat["source_avg_other_families"].as_f64().unwrap() < 0.05,
        "DPC source must have near-zero avg other families: {dpc_stat}"
    );
    let ohs_stat = sources_arr
        .iter()
        .find(|s| s["parent_key"] == "HOST:open-hs.example")
        .expect("open health system source");
    assert!(
        ohs_stat["source_avg_other_families"].as_f64().unwrap() >= 2.5,
        "open health system must have high avg other families: {ohs_stat}"
    );

    let captive_arr = report["captive_buildings"].as_array().unwrap();
    assert!(
        captive_arr.iter().any(|c| {
            c["building_key"] == "100|CAPTIVE|90001"
                && c["family_key"] == "HOST:captive-sys.example"
                && c["kappa_bldg"].as_f64().unwrap() > 0.99
        }),
        "expected CA captive hospital discovered: {captive_arr:?}"
    );
    assert!(
        captive_arr.iter().any(|c| {
            c["building_key"] == "200|IS|96813" && c["family_key"] == "HOST:captive-sys.example"
        }),
        "expected HI few-clinic captive building discovered: {captive_arr:?}"
    );
    assert!(
        !captive_arr
            .iter()
            .any(|c| c["building_key"] == "999|HQ|90002"),
        "unanchored HQ dump must be rejected: {captive_arr:?}"
    );
    assert!(
        !captive_arr
            .iter()
            .any(|c| c["building_key"] == "300|REPLICA|10001"),
        "replicated-roster building must be rejected: {captive_arr:?}"
    );

    // Check scores: unanchored cap_15 and unanchored dpc_4141 must be uplifted with _unmatched_score!
    let scores_txt = fs::read_to_string(root.join("scores_full")).unwrap();
    let by_lk: HashMap<String, Vec<String>> = scores_txt
        .lines()
        .map(|line| {
            let cols: Vec<String> = line.split('\t').map(str::to_owned).collect();
            (cols[0].clone(), cols)
        })
        .collect();
    let cap15_score: i16 = by_lk["cap_15"][10].parse().unwrap();
    let cap15_json: serde_json::Value = serde_json::from_str(&by_lk["cap_15"][12]).unwrap();
    assert!(
        (45..=59).contains(&cap15_score),
        "captive unanchored hospital row should uplift to 45..=59, got {cap15_score}"
    );
    assert!(
        cap15_json
            .get("_unmatched_score")
            .and_then(|v| v.as_i64())
            .is_some_and(|u| u < i64::from(cap15_score)),
        "captive uplift must emit lower _unmatched_score: {cap15_json}"
    );
    let dpc_unanc_score: i16 = by_lk["dpc_4141"][10].parse().unwrap();
    let dpc_unanc_json: serde_json::Value = serde_json::from_str(&by_lk["dpc_4141"][12]).unwrap();
    assert!(
        (45..=59).contains(&dpc_unanc_score),
        "first-party DPC unanchored clinic should uplift to 45..=59, got {dpc_unanc_score}"
    );
    assert!(
        dpc_unanc_json.get("_unmatched_score").is_some(),
        "DPC uplift must emit _unmatched_score: {dpc_unanc_json}"
    );

    // Pin stats + captive_buildings and verify exact bit-for-bit parity on a partial subset!
    let stats_in_entries: Vec<serde_json::Value> = sources_arr
        .iter()
        .map(|s| {
            serde_json::json!({
                "channel": s["channel"],
                "parent_key": s["parent_key"],
                "n_npis": s["n_npis"],
                "llr_pos": s["llr_pos"],
                "llr_neg": s["llr_neg"],
                "sensitivity_p": s["p"],
                "false_positive_q": s["q"],
                "scoring_version": 14,
                "canonical_parent_key": null,
                "covered_states": s["covered_states"],
                "high_rho_peers": s["high_rho_peers"],
                "source_avg_other_families": s["source_avg_other_families"],
            })
        })
        .collect();
    fs::write(
        root.join("stats_in.json"),
        serde_json::to_string(&stats_in_entries).unwrap(),
    )
    .unwrap();
    fs::write(
        root.join("captive_in.json"),
        serde_json::to_string(captive_arr).unwrap(),
    )
    .unwrap();
    let pinned = Command::new(env!("CARGO_BIN_EXE_address_corroboration_score"))
        .current_dir(root)
        .args([
            "--stage",
            "stage",
            "--fhir",
            "fhir",
            "--fhir-sources",
            "sources",
            "--recent-cutoff",
            "2024-10-01",
            "--scores-out",
            "scores_pinned",
            "--stats-out",
            "stats_pinned.json",
            "--stats-in",
            "stats_in.json",
            "--captive-buildings-in",
            "captive_in.json",
            "--work-dir",
            "work_pinned",
            "--shards",
            "2",
        ])
        .output()
        .unwrap();
    assert!(
        pinned.status.success(),
        "{}",
        String::from_utf8_lossy(&pinned.stderr)
    );
    let pinned_txt = fs::read_to_string(root.join("scores_pinned")).unwrap();
    let pinned_by_lk: HashMap<String, String> = pinned_txt
        .lines()
        .map(|line| (line.split('\t').next().unwrap().to_owned(), line.to_owned()))
        .collect();
    let full_by_lk: HashMap<String, String> = scores_txt
        .lines()
        .map(|line| (line.split('\t').next().unwrap().to_owned(), line.to_owned()))
        .collect();
    assert_eq!(
        pinned_by_lk, full_by_lk,
        "pinned V14 run must match full V14 run bit-for-bit"
    );
}

#[test]
fn v14_cli_small_source_census_low_prec_guard_and_med_anchor() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let mut stage = String::new();
    let mut fhir = String::new();
    let sources = concat!(
        "src_fp\tFirst Party Clinic\thttps://fp-clinic.example.org/fhir\t2026-01-01\tt\tt\n",
        "src_lowp\tLow Prec Feed\thttps://lowp-feed.example.org/fhir\t2026-01-01\tt\tf\n",
        "src_off\tOff Stage Source\thttps://off-stage.example.org/fhir\t2026-01-01\tt\tf\n",
    );
    // All NPIs avoid % 100 == 0 so base EM sample is EMPTY -> Pass 1B must still fit every small source!
    for i in 1..=12 {
        let npi = 5001 + i;
        writeln!(stage, "lp_st_{i}\t{npi}\t700 Fake Street\t\\N\t94105\t\\N\t\\N\tpractice\t0\t\\N\tCA\t37.79\t-122.40\tstreet\tindividual\t2025-01-01").unwrap();
        if i <= 4 {
            // city_zip primary at the exact same building must NOT fabricate a street Route B anchor!
            writeln!(stage, "lp_cz_{i}\t{npi}\t700 Fake Street\t\\N\t94105\t\\N\t\\N\tprimary\t1\t2025-01-01\tCA\t37.79\t-122.40\tcity_zip\tindividual\t2025-01-01").unwrap();
        }
        writeln!(
            fhir,
            "{npi}\t700 Fake Street\t\\N\t94105\t\\N\t\\N\tsrc_lowp"
        )
        .unwrap();
    }
    // Off-stage-only small source + payer-free NPIs in NY to test exact census & global_by_state.
    for i in 1..=5 {
        let npi = 5201 + i;
        writeln!(stage, "off_{i}\t{npi}\t{i} Stage Rd\t\\N\t78701\t\\N\t\\N\tprimary\t1\t2025-01-01\tTX\t30.26\t-97.74\tstreet\tindividual\t2025-01-01").unwrap();
        writeln!(
            fhir,
            "{npi}\t{i} Missing Blvd\t\\N\t78701\t\\N\t\\N\tsrc_off"
        )
        .unwrap();
        writeln!(fhir, "{npi}\t{i} Extra Blvd\t\\N\t78701\t\\N\t\\N\tsrc_off").unwrap();
    }
    for i in 1..=10 {
        let npi = 5301 + i;
        writeln!(stage, "pf_{i}\t{npi}\t{i} PayerFree Ave\t\\N\t10110\t\\N\t\\N\tprimary\t1\t2025-01-01\tNY\t40.75\t-73.98\tstreet\tindividual\t2025-01-01").unwrap();
    }
    // 1-payer first-party cms_doctors building 1500 miles from primary -> V14 distance anchor (no -1.05 GEO_FAR_PENALTY)!
    for i in 1..=12 {
        let npi = 5401 + i;
        writeln!(stage, "fp_cal_{i}\t{npi}\t{i} Direct Med Rd\t\\N\t78701\t\\N\t\\N\tprimary\t5\t2025-01-01\tTX\t30.26\t-97.74\tstreet\tindividual\t2025-01-01").unwrap();
        writeln!(
            fhir,
            "{npi}\t{i} Direct Med Rd\t\\N\t78701\t\\N\t\\N\tsrc_fp"
        )
        .unwrap();
    }
    writeln!(stage, "med_far_pri\t5501\t10 Old East Ave\t\\N\t10110\t\\N\t\\N\tprimary\t1\t2025-01-01\tNY\t40.75\t-73.98\tstreet\tindividual\t2025-01-01").unwrap();
    writeln!(stage, "med_far_doc\t5501\t20 Direct West Blvd\t\\N\t78701\t\\N\t\\N\tpractice\t4\t\\N\tTX\t30.26\t-97.74\tstreet\tindividual\t2025-01-01").unwrap();
    writeln!(
        fhir,
        "5501\t20 Direct West Blvd\t\\N\t78701\t\\N\t\\N\tsrc_fp"
    )
    .unwrap();

    fs::write(root.join("stage"), stage).unwrap();
    fs::write(root.join("sources"), sources).unwrap();
    fs::write(root.join("fhir"), fhir).unwrap();
    let out = Command::new(env!("CARGO_BIN_EXE_address_corroboration_score"))
        .current_dir(root)
        .args([
            "--stage",
            "stage",
            "--fhir",
            "fhir",
            "--fhir-sources",
            "sources",
            "--recent-cutoff",
            "2024-10-01",
            "--scores-out",
            "scores",
            "--stats-out",
            "stats.json",
            "--work-dir",
            "work",
            "--shards",
            "2",
            "--sample-mod",
            "100",
        ])
        .output()
        .unwrap();
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    let stats: serde_json::Value =
        serde_json::from_str(&fs::read_to_string(root.join("stats.json")).unwrap()).unwrap();
    // Low-precision city_zip primaries must NOT qualify 700 Fake Street for Route B!
    assert_eq!(stats["captive_buildings"].as_array().unwrap().len(), 0);
    // Off-stage small source still gets exact n_npis=5 and avg_locs_per_npi=2.0!
    let off_stat = stats["sources"]
        .as_array()
        .unwrap()
        .iter()
        .find(|s| s["parent_key"] == "HOST:off-stage.example.org")
        .expect("off-stage small source fitted in Pass 1B");
    assert_eq!(off_stat["n_npis"], 5);
    assert_eq!(off_stat["avg_locs_per_npi"], 2.0);
    // 1-payer first-party cms_doctors building becomes V14 distance anchor (uplifted with _unmatched_score).
    let scores_txt = fs::read_to_string(root.join("scores")).unwrap();
    let doc_cols: Vec<&str> = scores_txt
        .lines()
        .find(|l| l.starts_with("med_far_doc\t"))
        .unwrap()
        .split('\t')
        .collect();
    let doc_score: i16 = doc_cols[10].parse().unwrap();
    let doc_json: serde_json::Value = serde_json::from_str(doc_cols[12]).unwrap();
    assert!(doc_score >= 70, "1-payer captive cms_doctors V14 distance anchor should avoid -1.05 penalty, got {doc_score}");
    assert!(
        doc_json.get("_unmatched_score").is_some(),
        "expected _unmatched_score on V14 distance anchor uplift: {doc_json}"
    );

    // --captive-buildings-in must reject kappa_bldg <= 0 and uuid: keys.
    fs::write(root.join("empty_stats.json"), "[]").unwrap();
    for bad_cap in [
        r#"[{"scoring_version":14,"building_key":"10|MAIN|78701","family_key":"HOST:a.example","kappa_bldg":0.0}]"#,
        r#"[{"scoring_version":14,"building_key":"uuid:00000000-0000-0000-0000-000000000001","family_key":"HOST:a.example","kappa_bldg":1.0}]"#,
    ] {
        fs::write(root.join("bad_cap.json"), bad_cap).unwrap();
        let bad_out = Command::new(env!("CARGO_BIN_EXE_address_corroboration_score"))
            .current_dir(root)
            .args([
                "--stage",
                "stage",
                "--stats-in",
                "empty_stats.json",
                "--captive-buildings-in",
                "bad_cap.json",
                "--scores-out",
                "bad_scores",
                "--work-dir",
                "work_bad",
                "--shards",
                "1",
            ])
            .output()
            .unwrap();
        assert!(
            !bad_out.status.success(),
            "expected rejection for {bad_cap}"
        );
    }
}
