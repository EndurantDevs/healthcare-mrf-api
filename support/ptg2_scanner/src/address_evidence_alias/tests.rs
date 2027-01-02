use super::matching::{
    bare_unit_match_with_candidates, extract_bare_unit_candidates, match_pair,
    street_has_house_number,
};
use super::pipeline::{
    decode_copy_cow, load_aliases, load_memberships, marker_conflict, marker_set, pair_matches,
    sha256_file, topology_allows, write_candidates,
};
use super::types::{
    build_archive_row, copy_fields, identity_precision, invalid, parse_archive, ArchiveInput,
    ArchiveRow, MembershipRow, PreferredPair, RawAddress, RunConfig,
};
use super::*;
use crate::address_canon::address_evidence_features;
use crate::copy_format::{pg_text_copy_field, write_copy_fields};
use std::collections::{HashMap, HashSet};
use std::fs::File;
use std::io::{self, BufWriter, Write};
use std::path::Path;

fn row(first: &str, second: Option<&str>, strict_bits: i32) -> ArchiveRow {
    let raw = RawAddress {
        first: Some(first.to_string()),
        second: second.map(str::to_string),
        city: Some("Dallas".to_string()),
        state: Some("TX".to_string()),
        postal: Some("75001".to_string()),
        country: Some("US".to_string()),
    };
    let canonical = canonicalize_address(
        raw.first.as_deref(),
        raw.second.as_deref(),
        raw.city.as_deref(),
        raw.state.as_deref(),
        raw.postal.as_deref(),
        raw.country.as_deref(),
    );
    build_archive_row(ArchiveInput {
        key: canonical.address_key,
        identity: canonical.identity_key,
        precision: Some("street".to_string()),
        raw,
        strict_bits,
        merged: false,
        stored_state: Some("TX".to_string()),
        stored_zip: Some("75001".to_string()),
    })
}

fn write_archive(path: &Path, rows: &[ArchiveRow]) {
    let mut writer = BufWriter::new(File::create(path).unwrap());
    for row in rows {
        let strict_bits = row.strict_bits.to_string();
        write_copy_fields(
            &mut writer,
            &[
                pg_text_copy_field(row.key.as_deref()),
                pg_text_copy_field(row.identity.as_deref()),
                pg_text_copy_field(row.precision.as_deref()),
                pg_text_copy_field(row.raw.first.as_deref()),
                pg_text_copy_field(row.raw.second.as_deref()),
                pg_text_copy_field(row.raw.city.as_deref()),
                pg_text_copy_field(row.raw.state.as_deref()),
                pg_text_copy_field(row.raw.postal.as_deref()),
                pg_text_copy_field(row.raw.country.as_deref()),
                pg_text_copy_field(Some(&strict_bits)),
                pg_text_copy_field(row.merged.then_some("merged")),
                pg_text_copy_field(row.stored_state.as_deref()),
                pg_text_copy_field(row.stored_zip.as_deref()),
            ],
        )
        .unwrap();
    }
    writer.flush().unwrap();
}

#[test]
fn native_scanner_writes_the_reviewed_candidate_and_receipt() {
    let run_id = "00000000-0000-0000-0000-000000000001";
    let source = row("4007 Clarksville Pike 301", None, 1);
    let target = row("4007 Clarksville Pike", Some("Suite 301"), 6);
    let source_key = source.key.clone().unwrap();
    let target_key = target.key.clone().unwrap();
    let temporary = tempfile::tempdir().unwrap();
    let archive_path = temporary.path().join("archive.copy");
    let membership_path = temporary.path().join("memberships.copy");
    let aliases_path = temporary.path().join("aliases.copy");
    let config_path = temporary.path().join("config.json");
    let output_path = temporary.path().join("candidates.copy");
    let summary_path = temporary.path().join("summary.json");
    write_archive(&archive_path, &[source, target]);
    std::fs::write(
        &membership_path,
        format!(
            "1234567893\t{source_key}\t4007 Clarksville Pike 301\t\\N\tDallas\tTX\t75001\tUS\n\
             1234567893\t{target_key}\t4007 Clarksville Pike\tSuite 301\tDallas\tTX\t75001\tUS\n\
             1234567885\t{source_key}\t4007 Clarksville Pike 301\t\\N\tDallas\tTX\t75001\tUS\n\
             1234567885\t{target_key}\t4007 Clarksville Pike\tSuite 301\tDallas\tTX\t75001\tUS\n",
        ),
    )
    .unwrap();
    std::fs::write(&aliases_path, "").unwrap();
    std::fs::write(
        &config_path,
        format!(
            r#"{{"run_id":"{run_id}","state_code":null,"zip_prefix":null,"retry_shadow_run_id":null}}"#,
        ),
    )
    .unwrap();

    derive_evidence_alias_candidates(
        &archive_path,
        &membership_path,
        &aliases_path,
        &config_path,
        &output_path,
        &summary_path,
    )
    .unwrap();

    let candidates = std::fs::read_to_string(&output_path).unwrap();
    let fields = copy_fields(candidates.trim_end(), 14, "candidate").unwrap();
    assert_eq!(fields[0].as_deref(), Some(run_id));
    assert_eq!(fields[8].as_deref(), Some("eligible"));
    assert_eq!(fields[9].as_deref(), Some("pending"));
    assert_eq!(fields[10].as_deref(), Some("candidate_confirmed_bare_unit"));
    assert_eq!(fields[11].as_deref(), Some("exact"));
    assert_eq!(fields[12].as_deref(), Some("1234567885"));
    assert_eq!(fields[13].as_deref(), Some("2"));
    let summary: serde_json::Value =
        serde_json::from_reader(File::open(summary_path).unwrap()).unwrap();
    assert_eq!(summary["contract"], ADDRESS_EVIDENCE_ALIAS_NATIVE_CONTRACT);
    assert_eq!(summary["archive_rows"], 2);
    assert_eq!(summary["membership_rows"], 4);
    assert_eq!(summary["visible_memberships"], 4);
    assert_eq!(summary["candidate_rows"], 1);
    assert_eq!(summary["output_sha256"], sha256_file(&output_path).unwrap());
}

#[test]
fn native_scanner_exercises_optional_and_fail_closed_paths() {
    assert_eq!(invalid("fixture").kind(), io::ErrorKind::InvalidData);
    assert_eq!(
        invalid("fixture".to_string()).kind(),
        io::ErrorKind::InvalidData
    );
    assert!(copy_fields("one", 2, "fixture").is_err());
    let temporary = tempfile::tempdir().unwrap();
    let malformed_archive = temporary.path().join("malformed-archive.copy");
    let mut malformed_fields = vec!["\\N"; 13];
    malformed_fields[9] = "not-an-integer";
    std::fs::write(
        &malformed_archive,
        format!("{}\n", malformed_fields.join("\t")),
    )
    .unwrap();
    assert!(parse_archive(&malformed_archive).is_err());
    let aliases_path = temporary.path().join("aliases.copy");
    std::fs::write(&aliases_path, "\\N\ttarget\t\\N\n").unwrap();
    assert!(load_aliases(&aliases_path).is_err());
    std::fs::write(&aliases_path, "source\t\\N\t\\N\n").unwrap();
    assert!(load_aliases(&aliases_path).is_err());

    let original = row("10 N Main St", None, 1);
    let rebuilt = build_archive_row(ArchiveInput {
        key: original.key.clone(),
        identity: original.identity.clone(),
        precision: None,
        raw: original.raw.clone(),
        strict_bits: original.strict_bits,
        merged: false,
        stored_state: original.stored_state.clone(),
        stored_zip: original.stored_zip.clone(),
    });
    assert_eq!(
        identity_precision(rebuilt.identity.as_deref()),
        Some("street")
    );
    let config = RunConfig {
        run_id: "00000000-0000-0000-0000-000000000002".to_string(),
        state_code: Some("TX".to_string()),
        zip_prefix: Some("750".to_string()),
        retry_shadow_run_id: Some("00000000-0000-0000-0000-000000000003".to_string()),
    };
    let key = rebuilt.key.clone().unwrap();
    let memberships_path = temporary.path().join("memberships.copy");
    std::fs::write(
        &memberships_path,
        format!("1234567893\t{key}\t10 N Main St\t\\N\tDallas\tTX\t75001\tUS\n"),
    )
    .unwrap();
    let memberships = load_memberships(
        &memberships_path,
        &[rebuilt],
        &HashMap::from([(key.clone(), 0)]),
        &config,
        &HashMap::new(),
    )
    .unwrap();
    assert_eq!(
        memberships.rows,
        vec![MembershipRow {
            npi: 1234567893,
            index: 0,
            raw_override: None,
        }]
    );

    let source = row("20 Main", None, 1);
    let first_target = row("20 Main St", None, 6);
    let second_target = row("20 Main Ave", None, 6);
    assert!(topology_allows(
        &source,
        &first_target,
        &config,
        &HashMap::from([(
            source.key.clone().unwrap(),
            config.retry_shadow_run_id.clone(),
        )]),
        &HashSet::new(),
    ));
    let marker_rows = vec![original];
    let completion = marker_rows[0].marker_features.completion.clone();
    let markers = marker_set(&marker_rows, &[0], completion.as_deref());
    assert_eq!(markers.direction_count, 1);
    assert_eq!(markers.suffix_count, 1);
    assert!(markers.direction.is_some());
    assert!(markers.suffix.is_some());
    assert!(!marker_conflict(&marker_rows[0].features, markers));

    let output_path = temporary.path().join("sorted-candidates.copy");
    let candidate_rows = vec![source, first_target, second_target];
    let preferred = vec![
        PreferredPair {
            source: 0,
            target: 1,
            rule: "terminal_suffix_omission",
            evidence_npi: 1234567893,
            evidence_npi_count: 1,
            marker_conflict: false,
        },
        PreferredPair {
            source: 0,
            target: 2,
            rule: "terminal_suffix_omission",
            evidence_npi: 1234567893,
            evidence_npi_count: 1,
            marker_conflict: false,
        },
    ];
    let global_targets = HashMap::from([(0, HashSet::from([1, 2]))]);
    assert_eq!(
        write_candidates(
            &output_path,
            &config.run_id,
            &candidate_rows,
            preferred,
            &global_targets,
        )
        .unwrap(),
        2
    );

    let mut direction_source = row("902 7th Street North", Some("Suite 4"), 1);
    let direction_target = row("902 N 7TH ST", Some("Ste 4"), 6);
    direction_source.raw.first = None;
    assert_eq!(
        match_pair(&direction_source, &direction_target)
            .unwrap()
            .effective_first,
        ""
    );
    let invalid_config = temporary.path().join("invalid.json");
    std::fs::write(&invalid_config, "{").unwrap();
    assert!(derive_evidence_alias_candidates(
        &invalid_config,
        &invalid_config,
        &invalid_config,
        &invalid_config,
        &output_path,
        &output_path,
    )
    .is_err());
}

#[test]
fn native_matcher_covers_the_five_reviewed_exact_rules() {
    let cases = [
        (
            "4007 Clarksville Pike 301",
            None,
            "4007 Clarksville Pike",
            Some("Suite 301"),
            "candidate_confirmed_bare_unit",
        ),
        (
            "3009 North Ballas Road Suite:: 141A",
            None,
            "3009 N Ballas Rd",
            Some("Ste 141A"),
            "unit_designator_punctuation",
        ),
        (
            "7108 DE SOTO AVE",
            Some("105 C"),
            "7108 De Soto Avenue unit 105c",
            None,
            "candidate_confirmed_spaced_unit",
        ),
        (
            "100 Main St",
            Some("Unit 200"),
            "100 Main St",
            Some("Ste 200"),
            "unit_designator_synonym",
        ),
        (
            "902 7th Street North",
            Some("Suite 4"),
            "902 N 7TH ST",
            Some("Ste 4"),
            "direction_relocation",
        ),
        (
            "10 Main St",
            Some("Ste 4"),
            "10 N Main St",
            Some("Ste 4"),
            "missing_directional",
        ),
        (
            "15101 Glenwood",
            Some("Suite B"),
            "15101 Glenwood Ave",
            Some("Ste B"),
            "terminal_suffix_omission",
        ),
    ];
    for (source_first, source_second, target_first, target_second, expected) in cases {
        let source = row(source_first, source_second, 1);
        let target = row(target_first, target_second, 6);
        assert_eq!(match_pair(&source, &target).unwrap().rule, expected);
    }
    assert_eq!(
        match_pair(
            &row("3009 North Ballas Road", Some("Suite:: 141A"), 1),
            &row("3009 N Ballas Rd", Some("Ste 141A"), 6),
        )
        .unwrap()
        .rule,
        "unit_designator_punctuation"
    );
    // Single colon is directly unified by Canon V7 so source and target share an address_key.
    assert_eq!(
        row("3009 North Ballas Road Suite: 141A", None, 1).key,
        row("3009 N Ballas Rd", Some("Ste 141A"), 6).key
    );
}

#[test]
fn native_matcher_preserves_route_and_unit_negatives() {
    assert!(match_pair(
        &row("123 US Highway 64", None, 1),
        &row("123 US Highway", Some("Suite 64"), 6),
    )
    .is_none());
    assert!(match_pair(
        &row("1200 Farm To Market Road 500", None, 1),
        &row("1200 Farm To Market Road", Some("Suite 500"), 6),
    )
    .is_none());
    assert!(match_pair(
        &row("300 Country Rd 12a", None, 1),
        &row("300 Country Rd", Some("Suite 12a"), 6),
    )
    .is_none());
    assert!(match_pair(
        &row("902 7th Street North", Some("Suite 4"), 1),
        &row("902 N 7TH ST", Some("Ste 5"), 6),
    )
    .is_none());
    // Asymmetric unit synonym rank: ste cannot map to unit, and bldg is not a synonym.
    assert!(match_pair(
        &row("100 Main St", Some("Ste 200"), 1),
        &row("100 Main St", Some("Unit 200"), 6),
    )
    .is_none());
    assert!(match_pair(
        &row("100 Main St", Some("Bldg 200"), 1),
        &row("100 Main St", Some("Ste 200"), 6),
    )
    .is_none());
    // Asymmetric and numeric-house guards on missing_directional.
    assert!(match_pair(&row("10 N Main St", None, 1), &row("10 Main St", None, 6),).is_none());
    assert!(match_pair(&row("Main St", None, 1), &row("N Main St", None, 6),).is_none());
    assert!(match_pair(&row("1st Ave", None, 1), &row("N 1st Ave", None, 6),).is_none());
    assert!(match_pair(
        &row("10 Main St", Some("Unit 200"), 1),
        &row("10 N Main St", Some("Ste 200"), 6),
    )
    .is_none());
}

#[test]
fn bare_unit_does_not_treat_tab_second_line_as_postgres_blank() {
    assert!(match_pair(
        &row("4007 Clarksville Pike 301", Some("\t"), 1),
        &row("4007 Clarksville Pike", Some("Suite 301"), 6),
    )
    .is_none());
}

#[test]
fn bare_unit_does_not_treat_nbsp_second_line_as_postgres_blank() {
    assert!(match_pair(
        &row("4007 Clarksville Pike 301", Some("\u{00a0}"), 1),
        &row("4007 Clarksville Pike", Some("Suite 301"), 6),
    )
    .is_none());
}

#[test]
fn completion_keeps_a_lone_suffix_after_direction_removal() {
    let empty = address_evidence_features(None, None);
    assert!(empty.street.is_none());
    assert!(empty.suffix.is_none());
    assert!(empty.completion.is_none());
    assert_eq!(
        address_evidence_features(Some("N St"), None)
            .completion
            .as_deref(),
        Some("st")
    );
    assert_eq!(
        address_evidence_features(Some("St"), None)
            .completion
            .as_deref(),
        Some("st")
    );
}

#[test]
fn marker_set_excludes_postgres_null_completion_bucket() {
    assert_eq!(
        address_evidence_features(None, Some("Main"))
            .completion
            .as_deref(),
        Some("main")
    );
    assert_eq!(
        address_evidence_features(Some(""), Some("Main"))
            .completion
            .as_deref(),
        Some("main")
    );

    let mut rows = vec![row("N Main St", None, 1), row("S Main Ave", None, 1)];
    for row in &mut rows {
        row.marker_features.completion = None;
    }
    assert_eq!(rows[0].marker_features.completion, None);
    assert_eq!(rows[1].marker_features.completion, None);
    let markers = marker_set(&rows, &[0, 1], None);

    assert_eq!(markers.direction_count, 0);
    assert_eq!(markers.suffix_count, 0);
    assert!(markers.direction.is_none());
    assert!(markers.suffix.is_none());
}

#[test]
fn active_skip_count_does_not_require_street_precision() {
    let mut archived = row("10 Main St", None, 1);
    archived.precision = Some("premise".to_string());
    archived.visible_valid = false;
    let key = archived.key.clone().unwrap();
    let temporary = tempfile::tempdir().unwrap();
    let memberships_path = temporary.path().join("memberships.copy");
    std::fs::write(
        &memberships_path,
        format!("1234567893\t{key}\t10 Main St\t\\N\tDallas\tTX\t75001\tUS\n"),
    )
    .unwrap();
    let key_index = HashMap::from([(key.clone(), 0)]);
    let active_sources = HashMap::from([(key, None)]);

    let memberships = load_memberships(
        &memberships_path,
        &[archived],
        &key_index,
        &RunConfig {
            run_id: "00000000-0000-0000-0000-000000000001".to_string(),
            state_code: None,
            zip_prefix: None,
            retry_shadow_run_id: None,
        },
        &active_sources,
    )
    .unwrap();

    assert_eq!(memberships.source_count, 0);
    assert_eq!(memberships.active_skipped, 1);
    assert!(memberships.rows.is_empty());
}

#[test]
fn streaming_membership_loader_and_precomputed_bare_unit_preserve_parity() {
    assert_eq!(decode_copy_cow("plain").as_deref(), Some("plain"));
    assert_eq!(decode_copy_cow(r"\N"), None);
    assert_eq!(decode_copy_cow(r"a\tb").as_deref(), Some("a\tb"));

    let archived = row("10 Main St", None, 1);
    let key = archived.key.clone().unwrap();
    let temporary = tempfile::tempdir().unwrap();
    let cfg = RunConfig {
        run_id: "00000000-0000-0000-0000-000000000001".to_string(),
        state_code: None,
        zip_prefix: None,
        retry_shadow_run_id: None,
    };
    let key_index = HashMap::from([(key, 0)]);
    let active_sources = HashMap::new();

    for (name, body, expected) in [
        ("one.copy", "1234567893\n", "has 1 fields, expected 8"),
        ("two.copy", "1234567893\ta\n", "has 2 fields, expected 8"),
        (
            "three.copy",
            "1234567893\ta\tb\n",
            "has 3 fields, expected 8",
        ),
    ] {
        let path = temporary.path().join(name);
        std::fs::write(&path, body).unwrap();
        let err = load_memberships(
            &path,
            &[row("10 Main St", None, 1)],
            &key_index,
            &cfg,
            &active_sources,
        )
        .err()
        .unwrap();
        assert!(err.to_string().contains(expected), "{err}");
    }

    let dup_tail = row("100 Main St 200 200", None, 1);
    let target = row("100 Main St", Some("Suite 200"), 6);
    let cands = extract_bare_unit_candidates(&dup_tail);
    assert!(bare_unit_match_with_candidates(&dup_tail, &target, &cands).is_none());

    let two_token = row("100 Main St A 200", None, 1);
    let target_two = row("100 Main St", Some("Suite A200"), 6);
    let two_cands = extract_bare_unit_candidates(&two_token);
    let matched = bare_unit_match_with_candidates(&two_token, &target_two, &two_cands).unwrap();
    assert_eq!(matched.rule, "candidate_confirmed_bare_unit");

    assert!(street_has_house_number(
        &address_evidence_features(Some("123A Main St"), None),
        Some("123A Main St")
    ));
    assert!(!street_has_house_number(
        &address_evidence_features(Some("123 Main St"), None),
        Some("   ")
    ));

    // NULL first_line raw overrides and contradictory raw geography must revalidate and reject,
    // and vertical-tab separators (`2\x0bB`) and leading-zero multi-token tails (`0 5A`) match Python/SQL parity.
    let src_valid = row("100 Main St 200", None, 1);
    let src_key = src_valid.key.clone().unwrap();
    let tgt_ste = row("100 Main St", Some("Ste 200"), 6);
    let tgt_key = tgt_ste.key.clone().unwrap();
    let override_rows = vec![src_valid, tgt_ste];
    let override_index = HashMap::from([(src_key.clone(), 0u32), (tgt_key.clone(), 1u32)]);
    let override_path = temporary.path().join("raw_override_cases.copy");
    std::fs::write(
        &override_path,
        format!(
            "1234567893\t{src_key}\t100 Main St 200\t\\N\tDallas\tTX\t75001\tUS\n\
             1234567893\t{tgt_key}\t100 Main St\tSte 200\tDallas\tTX\t75001\tUS\n\
             1003000126\t{src_key}\t\\N\t100 Main St/200\tDallas\tTX\t75001\tUS\n\
             1003000126\t{tgt_key}\t100 Main St\tSte 200\tDallas\tTX\t75001\tUS\n\
             1111111112\t{src_key}\t100 Main St 200\t\\N\tNewark\tNJ\t07001\tUS\n\
             1111111112\t{tgt_key}\t100 Main St\tSte 200\tDallas\tTX\t75001\tUS\n\
             1222222220\t{src_key}\t100 Main St 200\t\\N\tDallas\tTX\t75001\tUS\n\
             1222222220\t{tgt_key}\t100 Main St\tSte 200\tNewark\tNJ\t07001\tUS\n\
             1333333338\t{src_key}\t100 Main St 200\t\\N\tDallas\t\\N\t\\N\tUS\n\
             1333333338\t{tgt_key}\t100 Main St\tSte 200\tDallas\tTX\t75001\tUS\n\
             1444444446\t{src_key}\t100 Main St 200\t\\N\tDallas\tTX\t75001\tUS\n\
             1444444446\t{tgt_key}\t100 Main St\tSte 200\tDallas\t\\N\t\\N\tUS\n\
             1555555550\t{src_key}\t100 Main St 200\t\\N\tDallas\tTX\t75001\tUS\n\
             1555555550\t{tgt_key}\t100 Main Street\tSuite 200\tDallas\tTX\t75001\tUS\n\
             1666666668\t{src_key}\t100 Main St 200\t\\N\tDallas\tTX\t75001\tUS\n\
             1666666668\t{tgt_key}\t999 Wrong Rd\tSte 200\tDallas\tTX\t75001\tUS\n\
             1777777776\t{src_key}\t100 Main St 200\t\\N\tDallas\tTX\t75001\tUS\n\
             1777777776\t{tgt_key}\t\\N\tSte 200\tDallas\tTX\t75001\tUS\n"
        ),
    )
    .unwrap();
    let override_mem = load_memberships(
        &override_path,
        &override_rows,
        &override_index,
        &cfg,
        &HashMap::new(),
    )
    .unwrap();
    let loaded_npis: HashSet<u64> = override_mem.rows.iter().map(|m| m.npi).collect();
    assert_eq!(
        loaded_npis,
        HashSet::from([
            1234567893, 1003000126, 1111111112, 1222222220, 1333333338, 1444444446, 1555555550,
            1666666668, 1777777776
        ])
    );
    let bad_row = override_mem
        .rows
        .iter()
        .find(|m| m.npi == 1003000126 && m.index == 0)
        .unwrap();
    assert!(bad_row.raw_override.is_some());
    let (override_matches, _) = pair_matches(
        &override_rows,
        &override_mem.rows,
        &cfg,
        &HashMap::new(),
        &HashSet::new(),
    );
    let matched_npis: HashSet<u64> = override_matches.iter().map(|m| m.npi).collect();
    assert_eq!(matched_npis, HashSet::from([1234567893, 1555555550]));

    let zero_tail = row("100 Main St 0 5A", None, 1);
    let target_5a = row("100 Main St", Some("Ste 5A"), 6);
    let zero_cands = extract_bare_unit_candidates(&zero_tail);
    let zero_match = bare_unit_match_with_candidates(&zero_tail, &target_5a, &zero_cands).unwrap();
    assert_eq!(zero_match.rule, "candidate_confirmed_bare_unit");

    let vt_src = row("100 Main St 2\x0bB", None, 1);
    let vt_tgt = row("100 Main St", Some("Ste 2B"), 6);
    assert!(match_pair(&vt_src, &vt_tgt).is_some());
}
