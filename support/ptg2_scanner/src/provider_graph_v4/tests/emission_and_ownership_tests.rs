use super::super::*;
use super::support_tests::*;

#[test]
fn heavy_bitmaps_are_exact_and_only_selected_when_dense_and_smaller() {
    let options = ProviderGraphV4Options::default();
    let dense: Vec<u32> = (10_000..15_000).collect();
    let bitmap = maybe_heavy_bitmap("npi_groups_exact", 7, &dense, &options)
        .unwrap()
        .unwrap();
    assert_eq!(bitmap.member_count, dense.len() as u64);
    assert_eq!(bitmap.member_base, 10_000);
    assert!(bitmap.raw_byte_count + 512 <= bitmap.vector_byte_count);
    assert_eq!(
        bitmap.raw_byte_count,
        24 + 625 + HEAVY_BITMAP_FRAGMENT_HEADER_BYTES as u64
    );
    let sparse: Vec<u32> = (0..5_000).map(|value| value * 100_000).collect();
    assert!(maybe_heavy_bitmap("npi_groups_exact", 7, &sparse, &options)
        .unwrap()
        .is_none());
}

#[test]
fn compiler_heavy_bitmap_fragments_carry_physical_member_counts() {
    let fixture = shared_pattern_fixture(512, 16);
    let options = ProviderGraphV4Options {
        member_page_bytes: 64,
        heavy_owner_member_threshold: 1,
        heavy_bitmap_minimum_savings_bytes: 0,
        ..ProviderGraphV4Options::default()
    };
    let summary = compile_provider_graph_v4(
        std::slice::from_ref(&fixture.shard),
        &fixture.provider_map,
        &fixture.output,
        options,
    )
    .unwrap();
    let heavy = summary
        .heavy_bitmaps
        .iter()
        .find(|bitmap| bitmap.relation == "npi_groups_exact" && bitmap.owner_key == 0)
        .unwrap();
    assert!(heavy.block_count > 1);
    let references: Vec<Value> =
        BufReader::new(File::open(&summary.reference_manifest_path).unwrap())
            .lines()
            .map(|line| serde_json::from_str(&line.unwrap()).unwrap())
            .filter(|value: &Value| {
                value["object_kind"] == heavy.object_kind
                    && value["block_key"].as_u64() == Some(u64::from(heavy.owner_key))
            })
            .collect();
    assert_eq!(references.len() as u64, heavy.block_count);
    assert_eq!(
        references
            .iter()
            .map(|value| value["entry_count"].as_u64().unwrap())
            .sum::<u64>(),
        heavy.member_count
    );
    assert_eq!(references[0]["entry_count"].as_u64(), Some(64));
    assert!(references[1..]
        .iter()
        .all(|value| value["entry_count"].as_u64().unwrap() > 0));
    assert!(references
        .iter()
        .all(|value| value["raw_byte_count"].as_u64().unwrap() <= 64));
    assert!(summary.heavy_bitmaps.len() >= 3);
    assert!(
        summary
            .heavy_bitmaps
            .iter()
            .map(|bitmap| bitmap.raw_byte_count)
            .sum::<u64>()
            > 64,
        "fixture must exceed the one-page streaming bound in aggregate"
    );
    let bitmap_payloads = copy_payloads_for_kind(&summary.block_copy_path, &heavy.object_kind);
    assert!(bitmap_payloads.iter().all(|payload| payload.len() <= 64));
    let bitmap_payload = bitmap_payloads
        .iter()
        .flat_map(|payload| {
            payload[HEAVY_BITMAP_FRAGMENT_HEADER_BYTES..]
                .iter()
                .copied()
        })
        .collect::<Vec<_>>();
    assert_eq!(
        bitmap_payloads.iter().map(Vec::len).sum::<usize>() as u64,
        heavy.raw_byte_count
    );
    assert_eq!(&bitmap_payload[..8], b"PTG2V4BM");
    assert_eq!(
        bitmap_payload[HEAVY_BITMAP_HEADER_BYTES..]
            .iter()
            .map(|byte| byte.count_ones())
            .sum::<u32>(),
        512
    );
    let relation = summary
        .relation_summaries
        .iter()
        .find(|relation| relation.relation == "npi_groups_exact")
        .unwrap();
    assert_eq!(relation.logical_member_count, 512);
    assert_eq!(relation.vector_member_count, 0);
    assert_eq!(
        summary.selected_encoded_bytes,
        match summary.selected_layout {
            ProviderGraphV4Layout::Direct => summary.direct_complete_encoded_bytes,
            ProviderGraphV4Layout::Pattern => summary.pattern_complete_encoded_bytes,
        }
    );
    assert!(!reference_kinds(&summary.reference_manifest_path)
        .iter()
        .any(|kind| kind == "v4_npi_groups_exact_members_v1"));
    let locator_payloads =
        copy_payloads_for_kind(&summary.block_copy_path, "v4_npi_groups_exact_locators_v1");
    assert_eq!(locator_payloads.len(), 1);
    assert_eq!(
        u64::from_le_bytes(locator_payloads[0][..8].try_into().unwrap()),
        0
    );
    assert_eq!(
        u32::from_le_bytes(locator_payloads[0][8..12].try_into().unwrap()),
        0
    );
}

#[test]
fn bitmap_fragment_hash_commits_identical_head_body_content_to_entry_count() {
    let content = vec![0x5a; 32];
    let framed = |fragment_no: u32, entry_count: u32| {
        let mut payload = vec![0; HEAVY_BITMAP_FRAGMENT_HEADER_BYTES];
        payload[..8].copy_from_slice(HEAVY_BITMAP_FRAGMENT_MAGIC);
        payload[8..12].copy_from_slice(&7u32.to_le_bytes());
        payload[12..16].copy_from_slice(&100u32.to_le_bytes());
        payload[16..20].copy_from_slice(&256u32.to_le_bytes());
        payload[20..24].copy_from_slice(&9u32.to_le_bytes());
        payload[24..28].copy_from_slice(&fragment_no.to_le_bytes());
        payload[28..32].copy_from_slice(&entry_count.to_le_bytes());
        payload.extend_from_slice(&content);
        payload
    };
    let head = framed(0, 1);
    let body = framed(1, 8);
    assert_eq!(
        &head[HEAVY_BITMAP_FRAGMENT_HEADER_BYTES..],
        &body[HEAVY_BITMAP_FRAGMENT_HEADER_BYTES..],
        "the regression requires deliberately identical logical fragment content"
    );
    assert_ne!(
        shared_block_hash("v4_test_heavy_bitmap_v1", "none", &head).unwrap(),
        shared_block_hash("v4_test_heavy_bitmap_v1", "none", &body).unwrap(),
        "payload-derived fragment metadata must prevent a CAS entry-count alias"
    );
}

#[test]
fn many_page_reference_spooling_is_bounded_and_low_budget_is_rejected() {
    let fixture = shared_pattern_fixture(512, 16);
    let options = ProviderGraphV4Options {
        member_page_bytes: 4,
        ..ProviderGraphV4Options::default()
    };
    let summary = compile_provider_graph_v4(
        std::slice::from_ref(&fixture.shard),
        &fixture.provider_map,
        &fixture.output,
        options.clone(),
    )
    .unwrap();
    assert!(summary.block_count > 1_000);
    assert!(
        summary.resource_admission.bounded_emission_buffer_bytes >= REFERENCE_SPOOL_FIXED_BYTES
    );

    let limited_output = fixture._temporary.path().join("limited-output");
    let limited = ProviderGraphV4Options {
        max_estimated_model_bytes: Some(
            summary
                .resource_admission
                .estimated_peak_bytes
                .checked_sub(1)
                .unwrap(),
        ),
        ..options
    };
    let error = compile_provider_graph_v4(
        std::slice::from_ref(&fixture.shard),
        &fixture.provider_map,
        &limited_output,
        limited,
    )
    .unwrap_err();
    assert!(error.to_string().contains("resource_admission"));
    assert!(!limited_output.join("v4-graph-blocks.copy").exists());
}

#[test]
fn compiler_output_race_preserves_foreign_path_and_removes_owned_partial_outputs() {
    let fixture = shared_pattern_fixture(16, 4);
    let raced_path = fixture.output.join("v4-provider-groups.copy");
    let mut injected = false;
    let mut sink = |event: &V4ProgressEvent| {
        if !injected && event.phase == "emit_bitmaps" {
            fs::write(&raced_path, b"caller-owned race").unwrap();
            injected = true;
        }
    };

    let error = compile_provider_graph_v4_with_progress(
        std::slice::from_ref(&fixture.shard),
        &fixture.provider_map,
        &fixture.output,
        ProviderGraphV4Options::default(),
        None,
        None,
        &mut sink,
    )
    .unwrap_err();
    assert!(injected);
    assert!(matches!(
        error,
        ProviderGraphV4Error::Io(ref source)
            if source.kind() == io::ErrorKind::AlreadyExists
    ));
    assert_eq!(fs::read(&raced_path).unwrap(), b"caller-owned race");
    for name in OUTPUT_NAMES {
        if name != "v4-provider-groups.copy" {
            assert!(
                fs::symlink_metadata(fixture.output.join(name)).is_err(),
                "run-owned partial output survived: {name}",
            );
        }
    }
}

#[cfg(unix)]
#[test]
fn compiler_output_rejects_dangling_symlink_without_following_or_removing_it() {
    use std::os::unix::fs::symlink;

    let fixture = independent_fixture();
    fs::create_dir_all(&fixture.output).unwrap();
    let target = fixture._temporary.path().join("caller-target.copy");
    let link = fixture.output.join("v4-summary.json");
    symlink(&target, &link).unwrap();

    let error = compile_provider_graph_v4(
        std::slice::from_ref(&fixture.shard),
        &fixture.provider_map,
        &fixture.output,
        ProviderGraphV4Options::default(),
    )
    .unwrap_err();
    assert!(error.to_string().contains("already exists"));
    assert!(fs::symlink_metadata(&link)
        .unwrap()
        .file_type()
        .is_symlink());
    assert!(!target.exists());
    for name in OUTPUT_NAMES {
        if name != "v4-summary.json" {
            assert!(fs::symlink_metadata(fixture.output.join(name)).is_err());
        }
    }
}

#[test]
fn output_ownership_rejects_root_escape_and_preserves_raced_file() {
    let temporary = tempfile::tempdir().unwrap();
    let root = temporary.path().join("output");
    fs::create_dir(&root).unwrap();
    let mut ownership = OutputOwnership::new(&root);
    let raced = root.join("v4-summary.json");
    fs::write(&raced, b"caller-owned").unwrap();
    assert!(ownership.create(&raced).is_err());
    let replaced = root.join("v4-patterns.copy");
    drop(ownership.create(&replaced).unwrap());
    fs::remove_file(&replaced).unwrap();
    fs::write(&replaced, b"replacement after create").unwrap();
    let escaped = temporary.path().join("v4-summary.json");
    assert!(ownership.create(&escaped).is_err());
    drop(ownership);
    assert_eq!(fs::read(&raced).unwrap(), b"caller-owned");
    assert_eq!(fs::read(&replaced).unwrap(), b"replacement after create");
    assert!(!escaped.exists());
}

#[cfg(unix)]
#[test]
fn output_ownership_pins_original_inode_until_cleanup() {
    let temporary = tempfile::tempdir().unwrap();
    for attempt in 0..64 {
        let root = temporary.path().join(format!("output-{attempt}"));
        fs::create_dir(&root).unwrap();
        let path = root.join("v4-patterns.copy");
        let mut ownership = OutputOwnership::new(&root);
        drop(ownership.create(&path).unwrap());
        fs::remove_file(&path).unwrap();
        let replacement = format!("caller replacement {attempt}");
        fs::write(&path, replacement.as_bytes()).unwrap();

        drop(ownership);

        assert_eq!(fs::read(&path).unwrap(), replacement.as_bytes());
    }
}

#[test]
fn compiler_progress_protocol_is_ordered_and_terminal() {
    let fixture = shared_pattern_fixture(64, 16);
    let mut events = Vec::new();
    {
        let mut sink = |event: &V4ProgressEvent| events.push(event.clone());
        compile_provider_graph_v4_with_progress(
            std::slice::from_ref(&fixture.shard),
            &fixture.provider_map,
            &fixture.output,
            ProviderGraphV4Options::default(),
            None,
            None,
            &mut sink,
        )
        .unwrap();
    }
    assert!(!events.is_empty());
    assert!(events.iter().all(|event| event.done <= event.total));
    assert!(events.windows(2).all(|pair| pair[1].seq == pair[0].seq + 1));
    for (phase, unit) in [
        ("load_factors", "factor_items"),
        ("build_model", "factor_items"),
    ] {
        let phase_events = events
            .iter()
            .filter(|event| event.phase == phase)
            .collect::<Vec<_>>();
        assert!(phase_events.len() > 2, "{phase} progress stayed static");
        let total = phase_events[0].total;
        assert!(total > 1);
        assert!(phase_events
            .iter()
            .all(|event| event.total == total && event.unit == unit));
        assert_eq!(phase_events[0].done, 0);
        assert!(phase_events
            .iter()
            .any(|event| event.done > 0 && event.done < total));
        assert_eq!(phase_events.last().unwrap().done, total);
    }
    let phases = [
        "resource_admission",
        "load_factors",
        "build_model",
        "derive_patterns",
        "derive_npi_patterns",
        "select_layout",
        "emit_relations",
        "emit_bitmaps",
        "emit_dictionaries",
        "complete",
    ];
    let mut previous_phase = 0usize;
    let mut previous_done = 0u64;
    for event in &events {
        let phase = phases
            .iter()
            .position(|phase| *phase == event.phase)
            .unwrap();
        assert!(phase >= previous_phase);
        if phase == previous_phase {
            assert!(event.done >= previous_done);
        } else {
            previous_phase = phase;
        }
        previous_done = event.done;
    }
    let terminal = events.last().unwrap();
    assert_eq!(terminal.version, PROGRESS_VERSION);
    assert_eq!(terminal.phase, "complete");
    assert!(terminal.terminal);
    assert_eq!((terminal.done, terminal.total), (1, 1));
}

#[test]
fn compiler_rejects_nonreciprocal_npi_group_input() {
    let mut fixture = independent_fixture();
    fixture.shard.provider_npi_group = write_membership(
        &fixture._temporary.path().join("wrong-npi-group.sidecar"),
        "shard-b",
        "provider_npi_group",
        [(npi(1_111_111_111), global(3, 2))],
        true,
    );
    let error = compile_provider_graph_v4(
        std::slice::from_ref(&fixture.shard),
        &fixture.provider_map,
        &fixture.output,
        ProviderGraphV4Options::default(),
    )
    .unwrap_err();
    assert!(error.to_string().contains("not reciprocal"));
    assert!(!fixture.output.join("v4-graph-blocks.copy").exists());
}

#[test]
fn compiler_rejects_missing_authoritative_set_factors() {
    let mut fixture = independent_fixture();
    fixture.shard.provider_set_component = write_membership(
        &fixture
            ._temporary
            .path()
            .join("incomplete-set-component.sidecar"),
        "shard-b",
        "provider_set_component",
        [(global(1, 1), global(2, 1))],
        false,
    );
    let error = compile_provider_graph_v4(
        std::slice::from_ref(&fixture.shard),
        &fixture.provider_map,
        &fixture.output,
        ProviderGraphV4Options::default(),
    )
    .unwrap_err();
    assert!(error
        .to_string()
        .contains("authoritative provider set has no components"));
    assert!(!fixture.output.join("v4-graph-blocks.copy").exists());
}

#[test]
fn compiler_rejects_missing_referenced_component_factors() {
    let mut fixture = independent_fixture();
    fixture.shard.provider_component_group = write_membership(
        &fixture
            ._temporary
            .path()
            .join("incomplete-component-group.sidecar"),
        "shard-b",
        "provider_component_group",
        [(global(2, 1), global(3, 1))],
        false,
    );
    let error = compile_provider_graph_v4(
        std::slice::from_ref(&fixture.shard),
        &fixture.provider_map,
        &fixture.output,
        ProviderGraphV4Options::default(),
    )
    .unwrap_err();
    assert!(error
        .to_string()
        .contains("referenced component has no groups"));
    assert!(!fixture.output.join("v4-graph-blocks.copy").exists());
}

#[test]
fn compiler_accepts_complete_tin_only_groups_without_npi_edges() {
    let mut fixture = independent_fixture();
    fixture.shard.provider_group_npi = write_membership(
        &fixture._temporary.path().join("empty-group-npi.sidecar"),
        "shard-b",
        "provider_group_npi",
        std::iter::empty::<(GlobalId, GlobalId)>(),
        false,
    );
    fixture.shard.provider_npi_group = write_membership(
        &fixture._temporary.path().join("empty-npi-group.sidecar"),
        "shard-b",
        "provider_npi_group",
        std::iter::empty::<(GlobalId, GlobalId)>(),
        false,
    );
    let summary = compile_provider_graph_v4(
        std::slice::from_ref(&fixture.shard),
        &fixture.provider_map,
        &fixture.output,
        ProviderGraphV4Options::default(),
    )
    .unwrap();
    assert_eq!(summary.observe.group_count, 2);
    assert_eq!(summary.observe.npi_count, 0);
    assert_eq!(summary.observe.group_npi_edge_count, 0);
    assert_eq!(summary.observe.provider_set_audit_npi_count, 0);
}

#[test]
fn derived_projection_is_admitted_after_factor_preflight() {
    let fixture = shared_pattern_fixture(64, 16);
    let baseline = resource_admission_preflight(
        std::slice::from_ref(&fixture.shard),
        &fixture.provider_map,
        &ProviderGraphV4Options::default(),
    )
    .unwrap();
    let limit = baseline
        .summary
        .estimated_peak_bytes
        .checked_add(1)
        .unwrap();
    let options = ProviderGraphV4Options {
        max_estimated_model_bytes: Some(limit),
        ..ProviderGraphV4Options::default()
    };
    assert!(resource_admission_preflight(
        std::slice::from_ref(&fixture.shard),
        &fixture.provider_map,
        &options,
    )
    .is_ok());
    let error = compile_provider_graph_v4(
        std::slice::from_ref(&fixture.shard),
        &fixture.provider_map,
        &fixture.output,
        options,
    )
    .unwrap_err();
    let message = error.to_string();
    assert!(message.contains("derived resident bytes"), "{message}");
    assert!(!fixture.output.join("v4-graph-blocks.copy").exists());
}
