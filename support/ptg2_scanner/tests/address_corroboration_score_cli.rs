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
    // Unsampled providers use the same fixed default payer weights. One shard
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
            "--scores-out",
            "scores",
            "--work-dir",
            "work",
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
    let scores: HashMap<_, _> = text
        .lines()
        .map(|line| {
            let cols: Vec<_> = line.split('\t').collect();
            (cols[0], cols[10].parse::<i16>().unwrap())
        })
        .collect();
    for npi in [101, 102, 103, 104] {
        assert_eq!(scores[format!("{npi}_other").as_str()], 44);
        assert_eq!(scores[format!("{npi}_missing").as_str()], 44);
        let score = scores[format!("{npi}_office").as_str()];
        if npi == 102 {
            assert_eq!(score, 44);
        } else {
            assert!(score >= 85, "{npi} scored {score}");
        }
    }
}
