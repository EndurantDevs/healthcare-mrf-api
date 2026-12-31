use super::super::*;
use super::support_tests::*;

#[test]
fn primitive_failures_and_existing_outputs_are_explicit() {
    assert!(parse_sha256("short").is_err());
    assert_eq!(decode_hex(b'A').unwrap(), 10);
    assert!(decode_hex(b'!').is_err());
    assert!(npi_from_global_id(global(9, 1)).is_err());
    assert!(npi_from_global_id([0; 16]).is_err());

    let temporary = tempfile::tempdir().unwrap();
    let mut bytes = standard_bytes(&[], &[]);
    bytes.push(0);
    let descriptor = descriptor_for_bytes(
        &temporary.path().join("trailing-byte.sidecar"),
        &bytes,
        STANDARD_FORMAT,
        0,
        0,
        None,
    );
    assert!(ValidatedArtifact::open(&descriptor).is_err());

    let fixture = independent_fixture();
    compile_provider_graph_v4(
        std::slice::from_ref(&fixture.shard),
        &fixture.provider_map,
        &fixture.output,
        ProviderGraphV4Options::default(),
    )
    .unwrap();
    assert!(compile_provider_graph_v4(
        std::slice::from_ref(&fixture.shard),
        &fixture.provider_map,
        &fixture.output,
        ProviderGraphV4Options::default(),
    )
    .is_err());

    let unfinished = temporary.path().join("unfinished.copy");
    drop(PgCopyFileWriter::create(&unfinished).unwrap());
    assert!(!unfinished.exists());
}

#[test]
fn encoding_and_relation_error_boundaries_are_explicit() {
    let json_error =
        ProviderGraphV4Error::from(serde_json::from_slice::<Value>(b"not-json").unwrap_err());
    assert!(json_error.to_string().contains("expected"));
    assert!(invalid_conversion::<u32, _>(u32::try_from(-1_i64), "conversion").is_err());

    assert_eq!(paged_encoded_bytes("coverage", 0, 4).unwrap(), 0);
    assert!(pg_copy_row_bytes("coverage", usize::MAX).is_err());
    assert!(paged_encoded_bytes("coverage", u64::MAX, 4).is_err());
    assert!(relation_encoded_bytes(
        &RelationShape {
            relation: "coverage",
            owner_count: 1,
            member_count: u64::MAX,
        },
        &ProviderGraphV4Options::default(),
    )
    .is_err());
    assert!(dictionary_copy_bytes(&[usize::MAX], 1).is_err());
    assert!(dictionary_copy_bytes(&[1], usize::MAX).is_err());

    let below_threshold = ProviderGraphV4Options {
        heavy_owner_member_threshold: 3,
        ..ProviderGraphV4Options::default()
    };
    assert!(maybe_heavy_bitmap("coverage", 0, &[], &below_threshold)
        .unwrap()
        .is_none());
    assert!(maybe_heavy_bitmap("coverage", 0, &[1, 2], &below_threshold)
        .unwrap()
        .is_none());
    let wide = ProviderGraphV4Options {
        heavy_owner_member_threshold: 2,
        heavy_bitmap_minimum_savings_bytes: 0,
        ..ProviderGraphV4Options::default()
    };
    assert!(maybe_heavy_bitmap("coverage", 0, &[0, u32::MAX], &wide)
        .unwrap()
        .is_none());

    let temporary = tempfile::tempdir().unwrap();
    let copy = temporary.path().join("blocks.copy");
    let references = temporary.path().join("references.jsonl");
    let mut cas = CasBlockWriter::create(&copy, &references).unwrap();
    assert!(cas
        .write_block(
            "coverage",
            0,
            0,
            u64::MAX,
            b"payload",
            BlockCoordinateMetadata::default(),
        )
        .is_err());
    let too_many_fields = vec![&[][..]; i16::MAX as usize + 1];
    assert!(cas.write_copy_row(&too_many_fields).is_err());
    cas.write_block(
        "coverage",
        0,
        0,
        1,
        b"first",
        BlockCoordinateMetadata::default(),
    )
    .unwrap();
    assert!(cas
        .write_block(
            "coverage",
            0,
            0,
            1,
            b"second",
            BlockCoordinateMetadata::default(),
        )
        .is_err());
    cas.finish().unwrap();

    let dictionary_path = temporary.path().join("dictionary.copy");
    let mut dictionary = PgCopyFileWriter::create(&dictionary_path).unwrap();
    assert!(dictionary.row(&too_many_fields).is_err());
    drop(dictionary);

    let options = ProviderGraphV4Options::default();
    let mut cas = CasBlockWriter::create(
        &temporary.path().join("relations.copy"),
        &temporary.path().join("relations.jsonl"),
    )
    .unwrap();
    let invalid_pages = ProviderGraphV4Options {
        member_page_bytes: 3,
        ..ProviderGraphV4Options::default()
    };
    assert!(RelationEmitter::new("coverage", 0, 1, &mut cas, &invalid_pages).is_err());

    {
        let mut emitter = RelationEmitter::new("coverage", 0, 1, &mut cas, &options).unwrap();
        assert!(emitter.push_owner(&[2, 1], false).is_err());
        emitter.push_owner(&[1], false).unwrap();
        assert!(emitter.push_owner(&[2], false).is_err());
    }
    {
        let emitter = RelationEmitter::new("coverage", 0, 1, &mut cas, &options).unwrap();
        assert!(emitter.finish().is_err());
    }
    {
        let mut emitter = RelationEmitter::new("coverage", 0, 1, &mut cas, &options).unwrap();
        emitter.logical_member_count = u64::MAX;
        assert!(emitter.push_owner(&[1], true).is_err());
    }
    {
        let mut emitter = RelationEmitter::new("coverage", 0, 1, &mut cas, &options).unwrap();
        emitter.vector_member_count = u64::MAX;
        assert!(emitter.push_owner(&[1], false).is_err());
    }
    {
        let mut emitter = RelationEmitter::new("coverage", 0, 0, &mut cas, &options).unwrap();
        emitter.flush_member_page().unwrap();
        emitter.flush_locator_page().unwrap();
        emitter.vector_member_count = u64::MAX;
        assert!(emitter.finish().is_err());
    }
    {
        let mut emitter =
            RelationEmitter::new("coverage", 0, usize::MAX, &mut cas, &options).unwrap();
        emitter.next_owner_index = usize::MAX;
        assert!(emitter.finish().is_err());
    }

    let mut events = Vec::new();
    let mut sink = |event: &V4ProgressEvent| events.push(event.clone());
    let mut progress = ProgressReporter::new(&mut sink);
    let fixture = independent_fixture();
    let mut admission = resource_admission_preflight(
        std::slice::from_ref(&fixture.shard),
        &fixture.provider_map,
        &ProviderGraphV4Options::default(),
    )
    .unwrap();
    let mut emission = RelationEmissionProgress {
        done: u64::MAX,
        total: u64::MAX,
        admission: &mut admission,
    };
    assert!(emission.owner(&mut progress).is_err());
    assert!(!events.is_empty() || emission.done == u64::MAX);
}

#[test]
fn bitmap_framing_and_reference_spools_fail_closed_at_runtime_boundaries() {
    let temporary = tempfile::tempdir().unwrap();

    assert!(
        CasBlockWriter::create(&temporary.path().join("parentless.copy"), Path::new("/"),).is_err()
    );

    let mut kind_limited = CasBlockWriter::create(
        &temporary.path().join("kind-limited.copy"),
        &temporary.path().join("kind-limited.jsonl"),
    )
    .unwrap();
    for index in 0..MAX_REFERENCE_OBJECT_KINDS {
        kind_limited
            .write_block(
                &format!("coverage_{index:02}"),
                0,
                0,
                1,
                b"x",
                BlockCoordinateMetadata::default(),
            )
            .unwrap();
    }
    assert!(kind_limited
        .write_block(
            "coverage_over_limit",
            0,
            0,
            1,
            b"x",
            BlockCoordinateMetadata::default(),
        )
        .unwrap_err()
        .to_string()
        .contains("object-kind count"));

    let mut row_limited = CasBlockWriter::create(
        &temporary.path().join("row-limited.copy"),
        &temporary.path().join("row-limited.jsonl"),
    )
    .unwrap();
    assert!(row_limited
        .write_block(
            &"x".repeat(REFERENCE_ENCODE_BUFFER_BYTES as usize),
            0,
            0,
            1,
            b"x",
            BlockCoordinateMetadata::default(),
        )
        .unwrap_err()
        .to_string()
        .contains("encode buffer"));

    let dense = (100..612).collect::<Vec<_>>();
    let bitmap_options = ProviderGraphV4Options {
        member_page_bytes: 64,
        heavy_owner_member_threshold: 1,
        heavy_bitmap_minimum_savings_bytes: 0,
        ..ProviderGraphV4Options::default()
    };
    let plan = maybe_heavy_bitmap("coverage", 0, &dense, &bitmap_options)
        .unwrap()
        .unwrap();

    let mut mismatch_cas = CasBlockWriter::create(
        &temporary.path().join("mismatch.copy"),
        &temporary.path().join("mismatch.jsonl"),
    )
    .unwrap();
    let mut mismatch_emitter =
        RelationEmitter::new("other", 0, 1, &mut mismatch_cas, &bitmap_options).unwrap();
    assert!(mismatch_emitter
        .emit_heavy_bitmap_streamed(plan, &dense, 64)
        .unwrap_err()
        .to_string()
        .contains("differs from its relation owner"));

    let mut small_page_cas = CasBlockWriter::create(
        &temporary.path().join("small-page.copy"),
        &temporary.path().join("small-page.jsonl"),
    )
    .unwrap();
    let mut small_page_emitter =
        RelationEmitter::new("coverage", 0, 1, &mut small_page_cas, &bitmap_options).unwrap();
    assert!(small_page_emitter
        .emit_heavy_bitmap_streamed(plan, &dense, HEAVY_BITMAP_FRAGMENT_HEADER_BYTES)
        .unwrap_err()
        .to_string()
        .contains("cannot contain its fragment frame"));

    let mut incomplete_plan = plan;
    incomplete_plan.logical_byte_count = HEAVY_BITMAP_HEADER_BYTES as u64;
    incomplete_plan.raw_byte_count =
        (HEAVY_BITMAP_HEADER_BYTES + HEAVY_BITMAP_FRAGMENT_HEADER_BYTES) as u64;
    let mut incomplete_cas = CasBlockWriter::create(
        &temporary.path().join("incomplete.copy"),
        &temporary.path().join("incomplete.jsonl"),
    )
    .unwrap();
    let mut incomplete_emitter =
        RelationEmitter::new("coverage", 0, 1, &mut incomplete_cas, &bitmap_options).unwrap();
    assert!(incomplete_emitter
        .emit_heavy_bitmap_streamed(incomplete_plan, &dense, 64)
        .unwrap_err()
        .to_string()
        .contains("did not consume every sorted member"));

    let mut wrong_size_plan = plan;
    wrong_size_plan.raw_byte_count += 1;
    let mut wrong_size_cas = CasBlockWriter::create(
        &temporary.path().join("wrong-size.copy"),
        &temporary.path().join("wrong-size.jsonl"),
    )
    .unwrap();
    let mut wrong_size_emitter =
        RelationEmitter::new("coverage", 0, 1, &mut wrong_size_cas, &bitmap_options).unwrap();
    assert!(wrong_size_emitter
        .emit_heavy_bitmap_streamed(wrong_size_plan, &dense, 64)
        .unwrap_err()
        .to_string()
        .contains("physical framing differs"));

    let out_of_order = [100, 200, 101];
    let out_of_order_plan = HeavyBitmapPlan {
        relation: "coverage",
        owner_key: 0,
        member_count: out_of_order.len() as u64,
        member_base: 100,
        member_span: 101,
        logical_byte_count: 37,
        raw_byte_count: 357,
        vector_byte_count: 12,
        encoded_byte_count: 0,
        block_count: 1,
    };
    let mut out_of_order_cas = CasBlockWriter::create(
        &temporary.path().join("out-of-order.copy"),
        &temporary.path().join("out-of-order.jsonl"),
    )
    .unwrap();
    let mut out_of_order_emitter =
        RelationEmitter::new("coverage", 0, 1, &mut out_of_order_cas, &bitmap_options).unwrap();
    assert!(out_of_order_emitter
        .emit_heavy_bitmap_streamed(out_of_order_plan, &out_of_order, 36)
        .unwrap_err()
        .to_string()
        .contains("not sorted and unique"));

    let mut wide_plan = plan;
    wide_plan.member_span = u64::from(u32::MAX) + 1;
    let mut wide_cas = CasBlockWriter::create(
        &temporary.path().join("wide.copy"),
        &temporary.path().join("wide.jsonl"),
    )
    .unwrap();
    let mut wide_emitter =
        RelationEmitter::new("coverage", 0, 1, &mut wide_cas, &bitmap_options).unwrap();
    assert!(wide_emitter
        .emit_heavy_bitmap_streamed(wide_plan, &dense, 64)
        .unwrap_err()
        .to_string()
        .contains("span exceeds uint32"));

    let bitmap_disabled_by_framing = ProviderGraphV4Options {
        member_page_bytes: HEAVY_BITMAP_FRAGMENT_HEADER_BYTES,
        heavy_owner_member_threshold: 1,
        heavy_bitmap_minimum_savings_bytes: 0,
        ..ProviderGraphV4Options::default()
    };
    assert!(
        maybe_heavy_bitmap("coverage", 0, &dense, &bitmap_disabled_by_framing,)
            .unwrap()
            .is_none()
    );
}

#[test]
fn remaining_option_resource_and_factor_boundaries_fail_closed() {
    for options in [
        ProviderGraphV4Options {
            max_set_components_per_fallback_set: 0,
            ..ProviderGraphV4Options::default()
        },
        ProviderGraphV4Options {
            max_online_group_keys_per_set: 0,
            ..ProviderGraphV4Options::default()
        },
        ProviderGraphV4Options {
            npi_prefix_target: 0,
            ..ProviderGraphV4Options::default()
        },
        ProviderGraphV4Options {
            max_npi_prefix_override_owners: 0,
            ..ProviderGraphV4Options::default()
        },
        ProviderGraphV4Options {
            max_npi_prefix_override_bytes: 0,
            ..ProviderGraphV4Options::default()
        },
        ProviderGraphV4Options {
            max_estimated_model_bytes: Some(0),
            ..ProviderGraphV4Options::default()
        },
        ProviderGraphV4Options {
            max_factor_edges: Some(0),
            ..ProviderGraphV4Options::default()
        },
    ] {
        assert!(options.validate().is_err());
    }

    let mut tracker = blank_admission(Some(8));
    tracker.reserve_projection("within limit", 8).unwrap();
    assert!(tracker.reserve_projection("over limit", 1).is_err());

    let mut tracker = blank_admission(None);
    tracker.summary.derived_projection_bytes = u64::MAX;
    assert!(tracker.reserve_projection("overflow", 1).is_err());

    let mut tracker = blank_admission(None);
    tracker.summary.base_estimated_model_bytes = u64::MAX;
    assert!(tracker.checked_peak(1, 0).is_err());
    tracker.summary.base_estimated_model_bytes = 0;
    assert!(tracker.checked_peak(u64::MAX, 1).is_err());
    tracker.summary.bounded_emission_buffer_bytes = 1;
    assert!(tracker.checked_peak(0, u64::MAX).is_err());

    let mut tracker = blank_admission(None);
    tracker.reserve_scratch_bytes("new high water", 8).unwrap();
    tracker
        .reserve_scratch_bytes("retained high water", 4)
        .unwrap();
    assert_eq!(tracker.summary.retained_scratch_high_water_bytes, 8);

    assert!(estimated_u32_capacity_bytes(usize::MAX).is_err());
    assert!(estimated_vec_owner_bytes(usize::MAX).is_err());
    assert!(checked_estimated_sum([u64::MAX, 1], "coverage overflow").is_err());
    assert!(map_key(&HashMap::new(), global(3, 1), "group").is_err());

    let mut events = Vec::new();
    let mut sink = |event: &V4ProgressEvent| events.push(event.clone());
    let mut progress = ProgressReporter::new(&mut sink);
    let mut done = u64::MAX;
    assert!(advance_build_progress(&mut progress, &mut done, u64::MAX).is_err());

    let fixture = independent_fixture();
    let provider_sets = ProviderSetMap::read(&fixture.provider_map).unwrap();
    let mut progress = ProgressReporter::new(&mut sink);
    let mut raw = load_raw_factors(std::slice::from_ref(&fixture.shard), &mut progress).unwrap();
    let first_set = provider_sets.globals_by_index[0];
    raw.set_components.insert(first_set, Vec::new());
    assert!(validate_factor_completeness(&raw, &provider_sets).is_err());
}

#[test]
fn heavy_prefix_and_online_work_boundaries_are_exact() {
    let dense = (100..612).collect::<Vec<_>>();
    let options = ProviderGraphV4Options {
        member_page_bytes: 64,
        locator_page_bytes: 48,
        heavy_owner_member_threshold: 1,
        heavy_bitmap_minimum_savings_bytes: 0,
        ..ProviderGraphV4Options::default()
    };
    let plan = maybe_heavy_bitmap("group_npis_exact", 0, &dense, &options)
        .unwrap()
        .unwrap();
    assert_eq!(
        heavy_prefix_fragment_count(plan, &dense, 0, options.member_page_bytes).unwrap(),
        0
    );
    assert!(
        heavy_prefix_fragment_count(plan, &dense, 1, HEAVY_BITMAP_FRAGMENT_HEADER_BYTES).is_err()
    );
    assert_eq!(
        heavy_prefix_fragment_count(plan, &dense, 1, options.member_page_bytes).unwrap(),
        1
    );
    assert!(
        heavy_prefix_fragment_count(plan, &dense, dense.len(), options.member_page_bytes).unwrap()
            > 1
    );

    let group_npis = vec![dense.clone(), Vec::new()];
    let physical = group_npi_physical_layout(&group_npis, &options).unwrap();
    let work = group_npi_batch_work(
        &[0, 1],
        &group_npis,
        &physical,
        16,
        options.member_page_bytes,
    )
    .unwrap();
    assert_eq!(work.relation_members, 16);
    assert_eq!(work.locator_pages, 1);
    assert!(work.member_pages > 0);
    assert_eq!(work.batches, 1);

    let empty = ordered_npi_prefix_for_sources(
        &[],
        &[],
        &[],
        &group_npi_physical_layout(&[], &options).unwrap(),
        &options,
        0,
        0,
    )
    .unwrap();
    assert!(empty.members.is_empty());
    assert!(empty.source_exhausted);

    let source_groups = vec![vec![0, 1], vec![0, 2], Vec::new()];
    let group_npis = vec![Vec::new(), vec![1], vec![2]];
    let physical = group_npi_physical_layout(&group_npis, &options).unwrap();
    let merged = ordered_npi_prefix_for_sources(
        &[0, 1, 2],
        &source_groups,
        &group_npis,
        &physical,
        &options,
        2,
        usize::MAX,
    )
    .unwrap();
    assert_eq!(merged.members, vec![1, 2]);
    assert_eq!(merged.unique_groups_visited, 3);
    assert!(merged.source_exhausted);
    assert!(merged.source_members_visited > merged.unique_groups_visited as u64);

    let bounded = ordered_npi_prefix_for_sources(
        &[0],
        &source_groups,
        &group_npis,
        &physical,
        &options,
        2,
        0,
    )
    .unwrap();
    assert!(!bounded.source_exhausted);
    assert!(bounded.members.is_empty());

    assert_eq!(nearest_rank(&[], 95), 0);
    assert_eq!(nearest_rank(&[1, 2, 3, 4], 50), 2);
    assert_eq!(pages_for_member_range(4, 0, 4), 0);
    assert_eq!(pages_for_member_range(3, 2, 4), 2);
    assert_eq!(
        pages_for_owner_prefixes(&[0, 1], &[Vec::new(), vec![1]], &[0, 0, 1], 1, 1),
        1
    );
    assert_eq!(locator_pages_for_owners(&[0, 1, 4, 5], 4), 2);

    for work in [
        OnlineGroupNpiWork {
            relation_members: 1,
            ..OnlineGroupNpiWork::default()
        },
        OnlineGroupNpiWork {
            locator_pages: 1,
            ..OnlineGroupNpiWork::default()
        },
        OnlineGroupNpiWork {
            member_pages: 1,
            ..OnlineGroupNpiWork::default()
        },
        OnlineGroupNpiWork {
            relation_bytes: 1,
            ..OnlineGroupNpiWork::default()
        },
        OnlineGroupNpiWork {
            batches: 1,
            ..OnlineGroupNpiWork::default()
        },
    ] {
        let zero_limits = ProviderGraphV4Options {
            max_online_group_npi_members_per_set: 0,
            max_online_group_npi_locator_pages_per_set: 0,
            max_online_group_npi_member_pages_per_set: 0,
            max_online_group_npi_bytes_per_set: 0,
            max_online_group_npi_batches_per_set: 0,
            ..ProviderGraphV4Options::default()
        };
        assert!(group_npi_work_exceeds_limits(work, &zero_limits));
    }
}

#[test]
fn override_caps_manifest_and_direct_heavy_relations_are_exercised() {
    let set_components = vec![vec![0]];
    let component_groups = vec![vec![0]];
    let set_patterns = vec![vec![0]];
    let pattern_groups = vec![vec![0]];
    let group_npis = vec![vec![0]];

    let mut admission = blank_admission(None);
    let sparse_capped = derive_npi_prefix_overrides(
        NpiPrefixInputs {
            set_base: 0,
            set_components: &set_components,
            component_groups: &component_groups,
            set_patterns: &set_patterns,
            pattern_groups: &pattern_groups,
            group_npis: &group_npis,
        },
        &ProviderGraphV4Options {
            max_online_group_keys_per_set: 0,
            max_npi_prefix_override_owners: 0,
            ..ProviderGraphV4Options::default()
        },
        &mut admission,
    )
    .unwrap();
    assert!(!sparse_capped.sparse_eligible);
    assert!(sparse_capped.complete_eligible);

    let mut admission = blank_admission(None);
    let complete_capped = derive_npi_prefix_overrides(
        NpiPrefixInputs {
            set_base: 0,
            set_components: &set_components,
            component_groups: &component_groups,
            set_patterns: &set_patterns,
            pattern_groups: &pattern_groups,
            group_npis: &group_npis,
        },
        &ProviderGraphV4Options {
            max_online_group_keys_per_set: 0,
            max_npi_prefix_override_bytes: 1,
            ..ProviderGraphV4Options::default()
        },
        &mut admission,
    )
    .unwrap();
    assert!(!complete_capped.sparse_eligible);
    assert!(!complete_capped.complete_eligible);

    let temporary = tempfile::tempdir().unwrap();
    let mut cas = CasBlockWriter::create(
        &temporary.path().join("ordered.copy"),
        &temporary.path().join("ordered.jsonl"),
    )
    .unwrap();
    let mut emitter = RelationEmitter::new(
        "ordered_coverage",
        0,
        1,
        &mut cas,
        &ProviderGraphV4Options::default(),
    )
    .unwrap();
    assert!(emitter.push_ordered_owner(&[1, 1]).is_err());

    let fixture = mixed_pattern_component_fixture(128);
    let options = ProviderGraphV4Options {
        member_page_bytes: 64,
        heavy_owner_member_threshold: 1,
        heavy_bitmap_minimum_savings_bytes: 0,
        max_set_patterns_per_set: 1,
        max_set_components_per_fallback_set: 1,
        ..ProviderGraphV4Options::default()
    };
    let summary = compile_provider_graph_v4(
        std::slice::from_ref(&fixture.shard),
        &fixture.provider_map,
        &fixture.output,
        options,
    )
    .unwrap();
    assert_eq!(summary.selected_layout, ProviderGraphV4Layout::Direct);
    assert!(summary
        .heavy_bitmaps
        .iter()
        .any(|bitmap| bitmap.relation == "set_groups_direct"));
}
