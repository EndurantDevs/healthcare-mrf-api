    #[test]
    fn producer_v3_csv_version_variants_canonicalize_only_with_strict_v3_metadata() {
        for variant in [
            "v3.0",
            "V3.0.0",
            "3.00",
            "3.0,0",
            "3.0.2",
            "3.2.0",
            "VERSION 4.0",
            "4.1.0",
            "4.3.0",
            "5.0.0",
            "2026.1.0",
            "9",
        ] {
            let mut records = csv_fixture_records(&fixture_tall_csv());
            let version_index = csv_fixture_index(&records[0], "version");
            records[1][version_index] = variant.to_owned();
            let (rows, summary) =
                run_fixture_with_summary(InputFormat::TallCsv, &csv_fixture_bytes(&records), false);
            assert_eq!(summary.schema_version, HOSPITAL_MRF_SCHEMA_VERSION);
            assert!(!rows["payer_charge"].is_empty());

            let mut v2_records = csv_fixture_records(&fixture_v2_csv(InputFormat::TallCsv, "2.0.0"));
            let v2_version_index = csv_fixture_index(&v2_records[0], "version");
            v2_records[1][v2_version_index] = variant.to_owned();
            assert_import_error(
                InputFormat::TallCsv,
                &csv_fixture_bytes(&v2_records),
                DEFAULT_MAX_FANOUT_ROWS,
                "unsupported CMS CSV version",
            );
        }
    }

    #[test]
    fn wide_csv_coalesces_folded_payer_partners_and_handles_orphan_or_blank_groups() {
        let mut records = csv_fixture_records(&fixture_wide_csv());
        for col in 0..records[2].len() {
            if records[2][col].starts_with("median_amount|")
                || records[2][col].starts_with("10th_percentile|")
                || records[2][col].starts_with("90th_percentile|")
                || records[2][col].starts_with("count|")
            {
                records[2][col] = records[2][col].replace("Payer, Inc.|Plan A", "PayerInc|PlanA");
            }
        }
        let extra_headers = [
            "median_amount|OrphanPayer|OrphanPlan",
            "10th_percentile|OrphanPayer|OrphanPlan",
            "90th_percentile|OrphanPayer|OrphanPlan",
            "count|OrphanPayer|OrphanPlan",
            "standard_charge||BlankPayerPlan|negotiated_dollar",
            "standard_charge||BlankPayerPlan|negotiated_percentage",
            "standard_charge||BlankPayerPlan|negotiated_algorithm",
            "median_amount||BlankPayerPlan",
            "10th_percentile||BlankPayerPlan",
            "90th_percentile||BlankPayerPlan",
            "count||BlankPayerPlan",
            "standard_charge||BlankPayerPlan|methodology",
            "additional_payer_notes||BlankPayerPlan",
            "standard_charge|PartialPayer|Plan B|negotiated_dollar",
            "standard_charge|PartialPayer|Plan B|methodology",
        ];
        let base_len = records[2].len();
        for row in &mut records {
            row.resize(base_len + extra_headers.len(), String::new());
        }
        for (offset, header) in extra_headers.iter().enumerate() {
            records[2][base_len + offset] = (*header).to_owned();
        }
        // Populate blank-payer group (skipped) and partial dollar-only payer (preserved).
        records[3][base_len + 4] = "99".to_owned();
        records[3][base_len + 11] = "fee schedule".to_owned();
        records[3][base_len + 13] = "42.5".to_owned();
        records[3][base_len + 14] = "fee schedule".to_owned();

        let rows = run_fixture(InputFormat::WideCsv, &csv_fixture_bytes(&records), false);
        let payer_rows = String::from_utf8(rows["payer_charge"].clone()).unwrap();
        assert!(payer_rows.contains("Payer, Inc."));
        assert!(payer_rows.contains("PartialPayer\tPlan B"));
        assert!(!payer_rows.contains("BlankPayerPlan"));

        // Populating an orphan statistics-only column must still fail closed.
        let mut bad_orphan = records.clone();
        bad_orphan[3][base_len] = "10".to_owned();
        assert_import_error(
            InputFormat::WideCsv,
            &csv_fixture_bytes(&bad_orphan),
            DEFAULT_MAX_FANOUT_ROWS,
            "orphan statistics column must be empty",
        );
    }

    #[test]
    fn csv_tolerates_trailing_nul_in_description_empty_modifier_payer_and_blank_json_provisions() {
        let mut nul_records = csv_fixture_records(&fixture_tall_csv());
        let desc_idx = csv_fixture_index(&nul_records[2], "description");
        nul_records[3][desc_idx] = "Infusion service \0".to_owned();
        let rows = run_fixture(InputFormat::TallCsv, &csv_fixture_bytes(&nul_records), false);
        let service_text = String::from_utf8(rows["service"].clone()).unwrap();
        assert!(service_text.contains("Infusion service"));
        assert!(!service_text.contains('\0'));

        // Whitespace + NUL description must remain invalid.
        nul_records[3][desc_idx] = " \0 ".to_owned();
        assert_import_error(
            InputFormat::TallCsv,
            &csv_fixture_bytes(&nul_records),
            DEFAULT_MAX_FANOUT_ROWS,
            "contains NUL",
        );

        // Tall CSV modifier row with named payer/plan and no adjustments/notes is skipped.
        let noop_modifier = append_csv_row(
            &fixture_tall_csv(),
            &[
                ("description", "No-op modifier row"),
                ("modifiers", "25"),
                ("payer_name", "Payer, Inc."),
                ("plan_name", "Plan A"),
            ],
        );
        let mod_rows = run_fixture(InputFormat::TallCsv, &noop_modifier, false);
        assert!(mod_rows["modifier"].is_empty());

        // Blank JSON general_contract_provisions entries are skipped without breaking ordinals.
        let mut json_payload: serde_json::Value = serde_json::from_slice(&fixture_json()).unwrap();
        json_payload["general_contract_provisions"] = json!([
            {"payer_name": "Payer A", "plan_name": "Plan 1", "description": ""},
            {"payer_name": "Payer B", "plan_name": "Plan 2", "description": "Active provision"}
        ]);
        let json_rows = run_fixture(
            InputFormat::Json,
            &serde_json::to_vec(&json_payload).unwrap(),
            false,
        );
        let prov_text = String::from_utf8(json_rows["contract_provision"].clone()).unwrap();
        assert_eq!(
            prov_text,
            "fixture-version\t0\tPayer B\tPlan 2\tActive provision\n"
        );
    }

    #[test]
    fn csv_normalizes_unambiguous_percent_billed_charges_methodology_variants() {
        for variant in [
            "percent of total billed charge",
            "percent ot total billed charges",
            "percent of billed charges",
            "percent of total charges",
            "Percent of Total Billed Chargers",
        ] {
            let mut records = csv_fixture_records(&fixture_tall_csv());
            let meth_idx = csv_fixture_index(&records[2], "standard_charge | methodology");
            records[3][meth_idx] = variant.to_owned();
            let rows = run_fixture(InputFormat::TallCsv, &csv_fixture_bytes(&records), false);
            let payer_text = String::from_utf8(rows["payer_charge"].clone()).unwrap();
            assert!(
                payer_text.contains("\tpercent of total billed charges\t"),
                "variant {variant} did not canonicalize: {payer_text}"
            );
        }

        // Strict JSON rejects CSV spelling variants.
        let mut json_payload: serde_json::Value = serde_json::from_slice(&fixture_json()).unwrap();
        *json_payload
            .pointer_mut("/standard_charge_information/0/standard_charges/0/payers_information/0/methodology")
            .unwrap() = json!("percent of billed charges");
        assert_import_error(
            InputFormat::Json,
            &serde_json::to_vec(&json_payload).unwrap(),
            DEFAULT_MAX_FANOUT_ROWS,
            "invalid standard charge methodology",
        );

        // Unrecognized CSV methodologies remain rejected.
        let mut bad_records = csv_fixture_records(&fixture_tall_csv());
        let meth_idx = csv_fixture_index(&bad_records[2], "standard_charge | methodology");
        bad_records[3][meth_idx] = "mystery formula".to_owned();
        assert_import_error(
            InputFormat::TallCsv,
            &csv_fixture_bytes(&bad_records),
            DEFAULT_MAX_FANOUT_ROWS,
            "invalid standard charge methodology",
        );
    }
