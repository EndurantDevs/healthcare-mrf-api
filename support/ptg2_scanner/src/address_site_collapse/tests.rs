//! Unit tests for the Rust same-site address collapse planner.

use super::{
    parse_unit_signature, plan_same_site_collapse, SiteCollapseGroupInput, SiteCollapseRowInput,
};

fn sample_row(
    row_index: usize,
    address_key: &str,
    site_key: &str,
    first_line: &str,
    second_line: &str,
    score: i64,
) -> SiteCollapseRowInput {
    SiteCollapseRowInput {
        row_index,
        address_key: address_key.to_string(),
        site_key: site_key.to_string(),
        first_line: first_line.to_string(),
        second_line: second_line.to_string(),
        deduped_line_variants: Vec::new(),
        calibrated_score: Some(score),
        is_calibrated: true,
        is_inferred: false,
        status_rank: 0,
        distinct_variant_fhir_payers: 2,
        srid_count: 2,
        source_count: 2,
        distinct_payer_count: 2,
        formatted_address_len: 40,
    }
}

#[test]
fn parses_suite_building_floor_and_wing_signatures() {
    let sig = parse_unit_signature("100 Main St", "Bldg B, Ste 200, 3rd Fl East Wing");
    assert_eq!(sig.containers, vec![("bldg".to_string(), "b".to_string())]);
    assert!(sig.tenants.is_empty());
    assert_eq!(
        sig.unparsed_tenants,
        vec![("ste".to_string(), "200".to_string())]
    );
    assert_eq!(sig.floors, vec!["3".to_string()]);
    assert_eq!(sig.wings, vec!["winge".to_string()]);
    assert!(!sig.has_pmb);
    assert!(!sig.has_compound_sep);
    assert!(!sig.has_unparsed_multi_unit);

    let structured = parse_unit_signature("100 Main St", "Bldg B, Ste 200");
    assert_eq!(
        structured.containers,
        vec![("bldg".to_string(), "b".to_string())]
    );
    assert_eq!(
        structured.tenants,
        vec![("ste".to_string(), "200".to_string())]
    );
    assert!(structured.residue.is_empty());
}

#[test]
fn detects_unicode_dash_ranges_and_hygiene_penalties() {
    let range_sig = parse_unit_signature("100 Main St", "Ste 100–200");
    assert!(range_sig.has_unparsed_multi_unit);

    let dup_sig = parse_unit_signature("100 Main St", "Building 4, Building 4");
    assert_eq!(dup_sig.hygiene_penalty, 2);

    let ph_sig = parse_unit_signature("100 Main St", "Suite Range");
    assert!(ph_sig.is_placeholder_unit);
}

#[test]
fn collapses_equivalent_spellings_and_folds_unique_bare_row() {
    let site = "00000000-0000-0000-0000-000000000001";
    let group = SiteCollapseGroupInput {
        visible_rows: vec![
            sample_row(0, site, site, "100 Main St", "", 92),
            sample_row(
                1,
                "00000000-0000-0000-0000-000000000002",
                site,
                "100 Main St",
                "Suite 200",
                92,
            ),
            sample_row(
                2,
                "00000000-0000-0000-0000-000000000003",
                site,
                "100 Main St",
                "Unit 0200",
                92,
            ),
        ],
        extra_ambiguity_rows: Vec::new(),
    };
    let plan = plan_same_site_collapse(&[group], true);
    assert_eq!(plan.len(), 1);
    assert_eq!(plan[0].len(), 1);
    assert_eq!(plan[0][0][0], 1);
    assert_eq!(plan[0][0].len(), 3);
}

#[test]
fn keeps_distinct_suites_and_blocks_bare_fold_when_ambiguous() {
    let site = "00000000-0000-0000-0000-000000000001";
    let group = SiteCollapseGroupInput {
        visible_rows: vec![
            sample_row(0, site, site, "100 Main St", "", 92),
            sample_row(
                1,
                "00000000-0000-0000-0000-000000000002",
                site,
                "100 Main St",
                "Suite 200",
                92,
            ),
            sample_row(
                2,
                "00000000-0000-0000-0000-000000000003",
                site,
                "100 Main St",
                "Suite 300",
                92,
            ),
        ],
        extra_ambiguity_rows: Vec::new(),
    };
    let plan = plan_same_site_collapse(&[group], true);
    assert_eq!(plan, vec![vec![vec![0], vec![1], vec![2]]]);
}

#[test]
fn handles_glued_placeholders_non_overlapping_ranges_and_floor_backtracking() {
    assert!(parse_unit_signature("100 Oak Road", "Suite 100 FlTBD").is_placeholder_unit);
    assert!(parse_unit_signature("100 Oak Road", "RoomTBD").is_placeholder_unit);
    assert_eq!(
        parse_unit_signature("100 Oak Road", "Ste100 Ste100").hygiene_penalty,
        2
    );
    assert_eq!(
        parse_unit_signature("100 Main St", "Floor / Floor").hygiene_penalty,
        2
    );

    assert!(parse_unit_signature("100 Oak Road", "Suite A-SuiteC").has_unparsed_multi_unit);
    assert!(parse_unit_signature("100 Oak Road", "Floor 2thru4 Suite 100").has_unparsed_multi_unit);
    assert!(parse_unit_signature("100 Oak Road", "FL2THRUFL4").has_unparsed_multi_unit);
    assert!(parse_unit_signature("100 Oak Road", "FL2toFL4").has_unparsed_multi_unit);
    assert!(
        parse_unit_signature("100 Oak Road", "Floor 2thruFL4 Suite 100").has_unparsed_multi_unit
    );
    assert!(
        parse_unit_signature("100 Oak Road", "Room 500 Basement101-103").has_unparsed_multi_unit
    );

    let tower_road = parse_unit_signature("100 Tower A-3 Road", "");
    assert_eq!(
        tower_road.containers,
        vec![("twr".to_string(), "a".to_string())]
    );
    assert_eq!(
        tower_road.unparsed_tenants,
        vec![("ste".to_string(), "3".to_string())]
    );
    let tower_num_st = parse_unit_signature("100 Tower 863-23 St", "");
    assert_eq!(
        tower_num_st.containers,
        vec![("twr".to_string(), "863".to_string())]
    );
    let bldg_num_st = parse_unit_signature("100 Bldg 2-104 St", "");
    assert_eq!(
        bldg_num_st.containers,
        vec![("bldg".to_string(), "2".to_string())]
    );

    assert!(!parse_unit_signature("100 Oak Road", "Suite 12-1-5").has_unparsed_multi_unit);
    assert!(!parse_unit_signature("100 Oak Road", "Suite 3-21-22").has_unparsed_multi_unit);
    assert!(!parse_unit_signature("100 Oak Road", "A-2nd Floor").has_unparsed_multi_unit);
    assert!(!parse_unit_signature("100 Oak Road", "C-2 Floor").has_unparsed_multi_unit);
    assert!(!parse_unit_signature("100 Main St", "Suite A-1 - A1").has_unparsed_multi_unit);

    let two_floors = parse_unit_signature("100 Main St", "2nd Floor 3 Floor");
    assert_eq!(two_floors.floors, vec!["2".to_string(), "3".to_string()]);
    assert!(two_floors.residue.is_empty());

    let bldg_floor = parse_unit_signature("100 Oak Road", "Bldg A-2nd Floor");
    assert_eq!(
        bldg_floor.containers,
        vec![
            ("bldg".to_string(), "a-2nd".to_string()),
            ("bldg".to_string(), "a".to_string()),
        ]
    );

    let doubled_backtrack = parse_unit_signature("100 Main St", "Ste Room / IV");
    assert_eq!(
        doubled_backtrack.unparsed_tenants,
        vec![("ste".to_string(), "room/iv".to_string())]
    );
}

#[test]
fn aggregates_row_container_residue_independently_of_variant_order() {
    let site = "00000000-0000-0000-0000-000000000001";
    let mut row_with_variants = sample_row(
        2,
        "00000000-0000-0000-0000-000000000004",
        site,
        "100 Oak Road",
        "Suite 5",
        92,
    );
    row_with_variants.deduped_line_variants = vec![
        ("100 Oak Road".to_string(), "Suite 5 Rear 3".to_string()),
        ("100 Oak Road".to_string(), "Suite 5 BldgA".to_string()),
    ];
    let group = SiteCollapseGroupInput {
        visible_rows: vec![
            sample_row(
                0,
                "00000000-0000-0000-0000-000000000002",
                site,
                "100 Oak Road",
                "Bldg A Suite 3-21",
                92,
            ),
            sample_row(
                1,
                "00000000-0000-0000-0000-000000000003",
                site,
                "100 Oak Road",
                "Bldg A Suite 321",
                92,
            ),
            row_with_variants,
        ],
        extra_ambiguity_rows: Vec::new(),
    };
    let plan = plan_same_site_collapse(&[group], true);
    assert_eq!(plan, vec![vec![vec![0], vec![1], vec![2]]]);
}

#[test]
fn merges_active_bare_with_unknown_suite_and_keeps_inactive_isolated() {
    let site = "00000000-0000-0000-0000-000000000001";
    let ak_suite = "00000000-0000-0000-0000-000000000002";

    let mut unknown_suite = sample_row(0, ak_suite, site, "600 Cedar Ave", "Suite 100", 90);
    unknown_suite.status_rank = 1;
    let mut active_bare = sample_row(1, site, site, "600 Cedar Ave", "", 90);
    active_bare.status_rank = 0;

    let merged_plan = plan_same_site_collapse(
        &[SiteCollapseGroupInput {
            visible_rows: vec![unknown_suite, active_bare.clone()],
            extra_ambiguity_rows: Vec::new(),
        }],
        true,
    );
    assert_eq!(merged_plan, vec![vec![vec![0, 1]]]);

    let mut inactive_suite = sample_row(0, ak_suite, site, "600 Cedar Ave", "Suite 100", 90);
    inactive_suite.status_rank = 2;
    let isolated_plan = plan_same_site_collapse(
        &[SiteCollapseGroupInput {
            visible_rows: vec![inactive_suite, active_bare],
            extra_ambiguity_rows: Vec::new(),
        }],
        true,
    );
    assert_eq!(isolated_plan, vec![vec![vec![0], vec![1]]]);

    let mut active_ste = sample_row(0, ak_suite, site, "600 Cedar Ave", "Ste 100", 90);
    active_ste.status_rank = 0;
    let mut unknown_suite_alias = sample_row(
        1,
        "00000000-0000-0000-0000-000000000003",
        site,
        "600 Cedar Ave",
        "Suite 100",
        90,
    );
    unknown_suite_alias.status_rank = 1;
    let alias_plan = plan_same_site_collapse(
        &[SiteCollapseGroupInput {
            visible_rows: vec![unknown_suite_alias, active_ste],
            extra_ambiguity_rows: Vec::new(),
        }],
        true,
    );
    assert_eq!(alias_plan, vec![vec![vec![0, 1]]]);
}
