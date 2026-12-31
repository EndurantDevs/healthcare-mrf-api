use super::*;

#[derive(Debug)]
pub(super) struct GraphModel {
    pub(super) set_base: u32,
    pub(super) set_components: Vec<Vec<u32>>,
    pub(super) component_groups: Vec<Vec<u32>>,
    pub(super) component_sets: Vec<Vec<u32>>,
    pub(super) group_components: Vec<Vec<u32>>,
    pub(super) group_npis: Vec<Vec<u32>>,
    pub(super) npi_groups: Vec<Vec<u32>>,
    pub(super) group_globals: Vec<GlobalId>,
    pub(super) component_globals: Vec<GlobalId>,
    pub(super) npis: Vec<u64>,
    pub(super) provider_set_audit_npis: Vec<(u32, u32, u64)>,
    pub(super) set_npi_prefix_overrides: Vec<Vec<u32>>,
    pub(super) provider_set_npi_prefix_override_metadata: Vec<(u32, u32, [u8; 32])>,
    pub(super) npi_prefix_complete_member_count: u64,
    pub(super) npi_prefix_complete_encoded_bytes: u64,
    pub(super) npi_prefix_complete_projection_encoded_bytes: u64,
    pub(super) npi_prefix_complete_eligible: bool,
    pub(super) npi_prefix_sparse_eligible: bool,
    pub(super) npi_prefix_sparse_owner_count: u64,
    pub(super) npi_prefix_sparse_member_count: u64,
    pub(super) npi_prefix_sparse_raw_bytes: u64,
    pub(super) npi_prefix_sparse_projection_encoded_bytes: u64,
    pub(super) group_patterns: Vec<u32>,
    pub(super) pattern_groups: Vec<Vec<u32>>,
    pub(super) pattern_sets: Vec<Vec<u32>>,
    pub(super) pattern_digests: Vec<[u8; 32]>,
    pub(super) set_patterns: Vec<Vec<u32>>,
    pub(super) npi_patterns: Vec<Vec<u32>>,
    pub(super) observe: V4ObserveCounters,
}

fn pattern_digest(set_keys: &[u32]) -> [u8; 32] {
    let mut hasher = Sha256::new();
    hasher.update(PATTERN_HASH_DOMAIN);
    hasher.update((set_keys.len() as u64).to_be_bytes());
    for key in set_keys {
        hasher.update(key.to_be_bytes());
    }
    hasher.finalize().into()
}

pub(super) fn build_graph_model(
    raw: &mut RawFactors,
    provider_sets: &ProviderSetMap,
    progress: &mut ProgressReporter<'_>,
    admission: &mut ResourceAdmissionTracker,
    options: &ProviderGraphV4Options,
) -> ProviderGraphV4Result<GraphModel> {
    validate_factor_completeness(raw, provider_sets)?;
    let set_component_edges = raw
        .set_components
        .values()
        .try_fold(0u64, |total, members| {
            total.checked_add(members.len() as u64)
        })
        .ok_or(invalid("V4 set/component work count overflows"))?;
    let component_group_edges = raw
        .component_groups
        .values()
        .try_fold(0u64, |total, members| {
            total.checked_add(members.len() as u64)
        })
        .ok_or(invalid("V4 component/group work count overflows"))?;
    let group_npi_edges = raw
        .group_npis
        .values()
        .try_fold(0u64, |total, members| {
            total.checked_add(members.len() as u64)
        })
        .ok_or(invalid("V4 group/NPI work count overflows"))?;
    let build_total = [
        raw.component_groups.len() as u64,
        set_component_edges,
        component_group_edges,
        raw.group_npis.len() as u64,
        group_npi_edges,
        raw.set_components.len() as u64,
        set_component_edges,
        raw.component_groups.len() as u64,
        component_group_edges,
        provider_sets.globals_by_index.len() as u64,
        set_component_edges,
        component_group_edges,
        raw.group_npis.len() as u64,
        group_npi_edges,
        group_npi_edges,
        component_group_edges,
        provider_sets.globals_by_index.len() as u64,
        set_component_edges,
    ]
    .into_iter()
    .try_fold(0u64, |total, count| total.checked_add(count))
    .ok_or(invalid("V4 model progress total overflows"))?;
    let mut build_done = 0u64;
    progress.periodic("build_model", 0, build_total, "factor_items");

    let component_globals = unique_sorted_globals(
        raw.component_groups
            .keys()
            .copied()
            .chain(raw.set_components.values().flatten().copied()),
        progress,
        &mut build_done,
        build_total,
    )?;
    let group_globals = unique_sorted_globals(
        raw.component_groups
            .values()
            .flatten()
            .copied()
            .chain(raw.group_npis.keys().copied()),
        progress,
        &mut build_done,
        build_total,
    )?;
    let npi_globals = unique_sorted_globals(
        raw.group_npis.values().flatten().copied(),
        progress,
        &mut build_done,
        build_total,
    )?;
    let npis = npi_globals
        .iter()
        .copied()
        .map(npi_from_global_id)
        .collect::<ProviderGraphV4Result<Vec<_>>>()?;
    let component_map = dense_global_map(&component_globals, "component")?;
    let group_map = dense_global_map(&group_globals, "group")?;
    let npi_map = dense_global_map(&npi_globals, "NPI")?;

    let mut set_components = vec![Vec::new(); provider_sets.globals_by_index.len()];
    for (set_global, component_globals_for_set) in std::mem::take(&mut raw.set_components) {
        let set_key = provider_sets.key(set_global)?;
        let set_index = provider_sets.index(set_key)?;
        let members = &mut set_components[set_index];
        for component in component_globals_for_set {
            members.push(map_key(&component_map, component, "component")?);
            advance_build_progress(progress, &mut build_done, build_total)?;
        }
        members.sort_unstable();
        members.dedup();
        advance_build_progress(progress, &mut build_done, build_total)?;
    }
    let mut component_groups = vec![Vec::new(); component_globals.len()];
    for (component_global, group_globals_for_component) in std::mem::take(&mut raw.component_groups)
    {
        let component = map_key(&component_map, component_global, "component")? as usize;
        for group in group_globals_for_component {
            component_groups[component].push(map_key(&group_map, group, "group")?);
            advance_build_progress(progress, &mut build_done, build_total)?;
        }
        component_groups[component].sort_unstable();
        component_groups[component].dedup();
        advance_build_progress(progress, &mut build_done, build_total)?;
    }
    let mut component_sets = vec![Vec::new(); component_globals.len()];
    for (set_index, components) in set_components.iter().enumerate() {
        let set_key = provider_sets
            .key_base
            .checked_add(set_index as u32)
            .ok_or(invalid("V4 provider-set key overflows"))?;
        for component in components {
            component_sets[*component as usize].push(set_key);
            advance_build_progress(progress, &mut build_done, build_total)?;
        }
        advance_build_progress(progress, &mut build_done, build_total)?;
    }
    let mut group_components = vec![Vec::new(); group_globals.len()];
    for (component, groups) in component_groups.iter().enumerate() {
        for group in groups {
            group_components[*group as usize].push(component as u32);
            advance_build_progress(progress, &mut build_done, build_total)?;
        }
    }
    for components in &mut group_components {
        components.sort_unstable();
        components.dedup();
    }
    let mut group_npis = vec![Vec::new(); group_globals.len()];
    for (group_global, npi_globals_for_group) in std::mem::take(&mut raw.group_npis) {
        let group = map_key(&group_map, group_global, "group")? as usize;
        for npi in npi_globals_for_group {
            group_npis[group].push(map_key(&npi_map, npi, "NPI")?);
            advance_build_progress(progress, &mut build_done, build_total)?;
        }
        group_npis[group].sort_unstable();
        group_npis[group].dedup();
        advance_build_progress(progress, &mut build_done, build_total)?;
    }
    drop(component_map);
    drop(group_map);
    drop(npi_map);
    drop(npi_globals);
    let mut npi_groups = vec![Vec::new(); npis.len()];
    for (group, members) in group_npis.iter().enumerate() {
        for npi in members {
            npi_groups[*npi as usize].push(group as u32);
            advance_build_progress(progress, &mut build_done, build_total)?;
        }
    }
    let mut component_audit_npis = Vec::with_capacity(component_groups.len());
    for groups in &component_groups {
        let mut audit_npi: Option<(u64, u32)> = None;
        for group in groups {
            if let Some(npi) = group_npis[*group as usize].first() {
                let candidate = (npis[*npi as usize], *group);
                audit_npi = Some(audit_npi.map_or(candidate, |current| current.min(candidate)));
            }
            advance_build_progress(progress, &mut build_done, build_total)?;
        }
        component_audit_npis.push(audit_npi);
    }
    let mut provider_set_audit_npis = Vec::new();
    for (set_index, components) in set_components.iter().enumerate() {
        let mut audit_npi: Option<(u64, u32)> = None;
        for component in components {
            if let Some(candidate) = component_audit_npis[*component as usize] {
                audit_npi = Some(audit_npi.map_or(candidate, |current| current.min(candidate)));
            }
            advance_build_progress(progress, &mut build_done, build_total)?;
        }
        if let Some((npi, group)) = audit_npi {
            let set_key = provider_sets
                .key_base
                .checked_add(set_index as u32)
                .ok_or(invalid("V4 provider-set audit key overflows"))?;
            provider_set_audit_npis.push((set_key, group, npi));
        }
        advance_build_progress(progress, &mut build_done, build_total)?;
    }
    if build_done != build_total {
        return Err(invalid("V4 model progress count differs from factor work"));
    }

    let mut scratch = Vec::new();
    let mut digest_candidates: HashMap<[u8; 32], Vec<u32>> = HashMap::new();
    admission.reserve_projection(
        "component-to-pattern memo",
        checked_estimated_sum(
            [
                ESTIMATED_VEC_OWNER_BYTES,
                estimated_u32_capacity_bytes(component_sets.len())?,
            ],
            "resource_admission: component-pattern memo bytes overflow",
        )?,
    )?;
    let mut component_pattern = vec![None; component_sets.len()];
    let mut component_tuple_pattern: HashMap<Vec<u32>, u32> = HashMap::new();
    let mut component_tuple_pattern_cache_member_count = 0u64;
    admission.reserve_projection(
        "group-to-pattern owner mapping",
        checked_estimated_sum(
            [
                ESTIMATED_VEC_OWNER_BYTES,
                estimated_u32_capacity_bytes(group_globals.len())?,
            ],
            "resource_admission: group-pattern projection byte count overflows",
        )?,
    )?;
    let mut group_patterns = Vec::with_capacity(group_globals.len());
    let mut pattern_sets: Vec<Vec<u32>> = Vec::new();
    let mut pattern_digests = Vec::new();
    let mut direct_edge_count = 0u64;
    let mut maximum_sets_per_group = 0u64;
    let mut empty_incidence_group_count = 0u64;
    let mut group_set_expansion_owner_visits = 0u64;
    let mut group_set_expansion_edge_visits = 0u64;
    let mut single_component_group_fast_path_count = 0u64;
    let mut multi_component_group_union_count = 0u64;
    progress.periodic(
        "derive_patterns",
        0,
        group_components.len() as u64,
        "groups",
    );
    for (group_index, components) in group_components.iter().enumerate() {
        group_set_expansion_owner_visits = group_set_expansion_owner_visits
            .checked_add(1)
            .ok_or(invalid("V4 group/set owner traversal count overflows"))?;
        let cached_pattern = if let [component] = components.as_slice() {
            single_component_group_fast_path_count = single_component_group_fast_path_count
                .checked_add(1)
                .ok_or(invalid("V4 single-component fast-path count overflows"))?;
            component_pattern[*component as usize]
        } else {
            component_tuple_pattern.get(components.as_slice()).copied()
        };
        let pattern = if let Some(pattern) = cached_pattern {
            pattern
        } else {
            let incidence = if let [component] = components.as_slice() {
                component_sets[*component as usize].as_slice()
            } else {
                if components.len() > 1 {
                    multi_component_group_union_count = multi_component_group_union_count
                        .checked_add(1)
                        .ok_or(invalid("V4 multi-component union count overflows"))?;
                }
                let scratch_members = components.iter().try_fold(0usize, |total, component| {
                    total
                        .checked_add(component_sets[*component as usize].len())
                        .ok_or(invalid(
                            "resource_admission: group/set union scratch count overflows",
                        ))
                })?;
                admission.reserve_scratch_members("group/set incidence union", scratch_members)?;
                sorted_union_into(
                    components
                        .iter()
                        .map(|component| component_sets[*component as usize].as_slice()),
                    &mut scratch,
                );
                scratch.as_slice()
            };
            group_set_expansion_edge_visits = group_set_expansion_edge_visits
                .checked_add(incidence.len() as u64)
                .ok_or(invalid("V4 group/set edge traversal count overflows"))?;
            let digest = pattern_digest(incidence);
            let matched = digest_candidates.get(&digest).and_then(|candidates| {
                candidates
                    .iter()
                    .copied()
                    .find(|candidate| pattern_sets[*candidate as usize] == incidence)
            });
            let pattern = if let Some(matched_pattern) = matched {
                matched_pattern
            } else {
                let new_pattern = invalid_conversion(
                    u32::try_from(pattern_sets.len()),
                    "V4 pattern dictionary exceeds uint32",
                )?;
                admission.reserve_projection(
                    "a distinct pattern incidence",
                    checked_estimated_sum(
                        [
                            ESTIMATED_VEC_OWNER_BYTES,
                            estimated_u32_capacity_bytes(incidence.len())?,
                            ESTIMATED_PATTERN_INDEX_BYTES,
                        ],
                        "resource_admission: distinct pattern byte count overflows",
                    )?,
                )?;
                pattern_sets.push(incidence.to_vec());
                pattern_digests.push(digest);
                digest_candidates
                    .entry(digest)
                    .or_default()
                    .push(new_pattern);
                new_pattern
            };
            if let [component] = components.as_slice() {
                component_pattern[*component as usize] = Some(pattern);
            } else {
                admission.reserve_projection(
                    "a multi-component tuple-to-pattern memo",
                    ESTIMATED_PATTERN_INDEX_BYTES
                        .checked_add(estimated_u32_capacity_bytes(components.len())?)
                        .ok_or(invalid(
                            "resource_admission: component-tuple memo bytes overflow",
                        ))?,
                )?;
                component_tuple_pattern_cache_member_count =
                    component_tuple_pattern_cache_member_count
                        .checked_add(components.len() as u64)
                        .ok_or(invalid("V4 component-tuple memo member count overflows"))?;
                component_tuple_pattern.insert(components.clone(), pattern);
            }
            pattern
        };
        let incidence_count = pattern_sets[pattern as usize].len() as u64;
        direct_edge_count = direct_edge_count
            .checked_add(incidence_count)
            .ok_or(invalid("V4 group/set incidence count overflows"))?;
        maximum_sets_per_group = maximum_sets_per_group.max(incidence_count);
        empty_incidence_group_count += u64::from(pattern_sets[pattern as usize].is_empty());
        group_patterns.push(pattern);
        progress.periodic(
            "derive_patterns",
            group_index as u64 + 1,
            group_components.len() as u64,
            "groups",
        );
    }
    admission.reserve_projection(
        "pattern-to-group projection",
        checked_estimated_sum(
            [
                estimated_vec_owner_bytes(pattern_sets.len())?,
                estimated_u32_capacity_bytes(group_patterns.len())?,
            ],
            "resource_admission: pattern-group projection byte count overflows",
        )?,
    )?;
    let mut pattern_groups = vec![Vec::new(); pattern_sets.len()];
    for (group, pattern) in group_patterns.iter().copied().enumerate() {
        pattern_groups[pattern as usize].push(group as u32);
    }
    let pattern_set_members = pattern_sets.iter().try_fold(0usize, |total, sets| {
        total.checked_add(sets.len()).ok_or(invalid(
            "resource_admission: pattern/set projection count overflows",
        ))
    })?;
    admission.reserve_projection(
        "set-to-pattern projection",
        checked_estimated_sum(
            [
                estimated_vec_owner_bytes(provider_sets.globals_by_index.len())?,
                estimated_u32_capacity_bytes(pattern_set_members)?,
            ],
            "resource_admission: set-pattern projection byte count overflows",
        )?,
    )?;
    let mut set_patterns = vec![Vec::new(); provider_sets.globals_by_index.len()];
    for (pattern, sets) in pattern_sets.iter().enumerate() {
        for set in sets {
            let index = provider_sets.index(*set)?;
            set_patterns[index].push(pattern as u32);
        }
    }
    let npi_pattern_member_upper_bound = npi_groups.iter().try_fold(0usize, |total, groups| {
        total.checked_add(groups.len()).ok_or(invalid(
            "resource_admission: NPI-pattern projection count overflows",
        ))
    })?;
    admission.reserve_projection(
        "NPI-to-pattern projection upper bound",
        checked_estimated_sum(
            [
                estimated_vec_owner_bytes(npi_groups.len())?,
                estimated_u32_capacity_bytes(npi_pattern_member_upper_bound)?,
            ],
            "resource_admission: NPI-pattern projection byte count overflows",
        )?,
    )?;
    let mut npi_patterns = Vec::with_capacity(npi_groups.len());
    let mut maximum_patterns_per_npi = 0u64;
    let mut npi_pattern_edge_count = 0u64;
    progress.periodic("derive_npi_patterns", 0, npi_groups.len() as u64, "npis");
    for (npi_index, groups) in npi_groups.iter().enumerate() {
        admission.reserve_scratch_members("NPI-pattern union", groups.len())?;
        scratch.clear();
        scratch.extend(groups.iter().map(|group| group_patterns[*group as usize]));
        scratch.sort_unstable();
        scratch.dedup();
        maximum_patterns_per_npi = maximum_patterns_per_npi.max(scratch.len() as u64);
        npi_pattern_edge_count = npi_pattern_edge_count.saturating_add(scratch.len() as u64);
        npi_patterns.push(scratch.clone());
        progress.periodic(
            "derive_npi_patterns",
            npi_index as u64 + 1,
            npi_groups.len() as u64,
            "npis",
        );
    }
    drop(scratch);
    admission.reserve_scratch_bytes(
        "NPI-pattern degree percentile sample",
        (npi_patterns.len() as u64).saturating_mul(16),
    )?;
    let mut npi_pattern_degrees = npi_patterns
        .iter()
        .map(|patterns| patterns.len() as u64)
        .collect::<Vec<_>>();
    npi_pattern_degrees.sort_unstable();
    let npi_patterns_per_npi_p50 = nearest_rank(&npi_pattern_degrees, 50);
    let npi_patterns_per_npi_p95 = nearest_rank(&npi_pattern_degrees, 95);
    let npi_patterns_per_npi_p99 = nearest_rank(&npi_pattern_degrees, 99);
    drop(npi_pattern_degrees);

    let mut npi_prefix_override_plan = derive_npi_prefix_overrides(
        NpiPrefixInputs {
            set_base: provider_sets.key_base,
            set_components: &set_components,
            component_groups: &component_groups,
            set_patterns: &set_patterns,
            pattern_groups: &pattern_groups,
            group_npis: &group_npis,
        },
        options,
        admission,
    )?;
    npi_prefix_override_plan.groups_to_target.sort_unstable();
    let npi_prefix_override_member_count = npi_prefix_override_plan
        .metadata
        .iter()
        .map(|(_, member_count, _)| u64::from(*member_count))
        .sum::<u64>();
    let npi_prefix_override_raw_bytes = npi_prefix_override_member_count
        .checked_mul(4)
        .ok_or(invalid("V4 NPI prefix override raw bytes overflow"))?;

    let set_component_edge_count = set_components.iter().map(Vec::len).sum::<usize>() as u64;
    let component_group_edge_count = component_groups.iter().map(Vec::len).sum::<usize>() as u64;
    let group_npi_edge_count = group_npis.iter().map(Vec::len).sum::<usize>() as u64;
    let group_component_edge_count = group_components.iter().map(Vec::len).sum::<usize>() as u64;
    let pattern_set_edge_count = pattern_sets.iter().map(Vec::len).sum::<usize>() as u64;
    let set_pattern_edge_count = set_patterns.iter().map(Vec::len).sum::<usize>() as u64;
    let maximum_groups_per_npi = npi_groups.iter().map(Vec::len).max().unwrap_or(0) as u64;
    let maximum_patterns_per_set = set_patterns.iter().map(Vec::len).max().unwrap_or(0) as u64;
    let maximum_components_per_set = set_components.iter().map(Vec::len).max().unwrap_or(0) as u64;
    let maximum_components_per_group =
        group_components.iter().map(Vec::len).max().unwrap_or(0) as u64;
    let multi_component_group_count = group_components
        .iter()
        .filter(|components| components.len() > 1)
        .count() as u64;
    let observe = V4ObserveCounters {
        component_count: component_globals.len() as u64,
        group_count: group_globals.len() as u64,
        provider_set_count: provider_sets.globals_by_index.len() as u64,
        provider_set_audit_npi_count: provider_set_audit_npis.len() as u64,
        npi_count: npis.len() as u64,
        set_component_edge_count,
        component_group_edge_count,
        group_npi_edge_count,
        group_component_edge_count,
        group_set_incidence_count: direct_edge_count,
        pattern_count: pattern_sets.len() as u64,
        pattern_set_edge_count,
        set_pattern_edge_count,
        npi_pattern_edge_count,
        multi_component_group_count,
        maximum_components_per_group,
        maximum_sets_per_group,
        maximum_groups_per_set: 0,
        maximum_groups_per_npi,
        maximum_patterns_per_npi,
        npi_patterns_per_npi_p50,
        npi_patterns_per_npi_p95,
        npi_patterns_per_npi_p99,
        maximum_patterns_per_set,
        maximum_components_per_set,
        pattern_overflow_set_count: 0,
        maximum_components_per_pattern_overflow_set: 0,
        pattern_component_over_cap_set_count: 0,
        pattern_component_over_cap_prefix_covered_set_count: 0,
        unsafe_pattern_component_set_count: 0,
        npi_prefix_group_unsafe_set_count: npi_prefix_override_plan.group_unsafe_set_count,
        npi_prefix_physical_unsafe_set_count: npi_prefix_override_plan.physical_unsafe_set_count,
        npi_prefix_simulated_set_count: npi_prefix_override_plan.groups_to_target.len() as u64,
        npi_prefix_group_merge_member_visits: npi_prefix_override_plan.group_merge_member_visits,
        npi_prefix_worst_online_probe_merge_member_visits: npi_prefix_override_plan
            .worst_online_probe_merge_member_visits,
        npi_prefix_override_owner_count: npi_prefix_override_plan.metadata.len() as u64,
        npi_prefix_override_member_count,
        npi_prefix_override_raw_bytes,
        npi_prefix_override_encoded_bytes: npi_prefix_override_plan.encoded_bytes,
        npi_prefix_groups_to_target_p50: nearest_rank(
            &npi_prefix_override_plan.groups_to_target,
            50,
        ),
        npi_prefix_groups_to_target_p95: nearest_rank(
            &npi_prefix_override_plan.groups_to_target,
            95,
        ),
        npi_prefix_groups_to_target_p99: nearest_rank(
            &npi_prefix_override_plan.groups_to_target,
            99,
        ),
        npi_prefix_groups_to_target_max: npi_prefix_override_plan
            .groups_to_target
            .last()
            .copied()
            .unwrap_or(0),
        npi_prefix_worst_provider_set_key: npi_prefix_override_plan.worst_provider_set_key,
        npi_prefix_worst_groups_to_target: npi_prefix_override_plan.worst_groups_to_target,
        npi_prefix_worst_provider_set_uses_override: npi_prefix_override_plan
            .worst_provider_set_uses_override,
        npi_prefix_worst_uses_component_fallback: npi_prefix_override_plan
            .worst_uses_component_fallback,
        npi_prefix_worst_member_count: npi_prefix_override_plan.worst_prefix_member_count,
        npi_prefix_worst_member_digest: npi_prefix_override_plan
            .worst_prefix_member_digest
            .map(|digest| hex(&digest)),
        npi_prefix_worst_source_owner_work: npi_prefix_override_plan.worst_source_work.owners,
        npi_prefix_worst_source_member_work: npi_prefix_override_plan.worst_source_work.members,
        npi_prefix_worst_source_page_work: npi_prefix_override_plan.worst_source_work.pages,
        npi_prefix_worst_source_byte_work: npi_prefix_override_plan.worst_source_work.bytes,
        npi_prefix_worst_group_npi_member_work: npi_prefix_override_plan
            .worst_group_npi_work
            .member_work(),
        npi_prefix_worst_group_npi_locator_page_work: npi_prefix_override_plan
            .worst_group_npi_work
            .locator_pages,
        npi_prefix_worst_group_npi_member_page_work: npi_prefix_override_plan
            .worst_group_npi_work
            .member_pages,
        npi_prefix_worst_group_npi_byte_work: npi_prefix_override_plan
            .worst_group_npi_work
            .byte_work(),
        npi_prefix_worst_group_npi_batch_work: npi_prefix_override_plan
            .worst_group_npi_work
            .batches,
        npi_prefix_worst_online_provider_set_key: npi_prefix_override_plan
            .worst_online_provider_set_key,
        npi_prefix_worst_online_groups_to_target: npi_prefix_override_plan
            .worst_online_groups_to_target,
        npi_prefix_worst_online_groups_to_target_exact: npi_prefix_override_plan
            .worst_online_groups_to_target_exact,
        npi_prefix_worst_online_uses_component_fallback: npi_prefix_override_plan
            .worst_online_uses_component_fallback,
        npi_prefix_worst_online_group_work_bound: npi_prefix_override_plan
            .worst_online_group_work_bound,
        npi_prefix_worst_online_member_count: npi_prefix_override_plan
            .worst_online_prefix_member_count,
        npi_prefix_worst_online_member_digest: npi_prefix_override_plan
            .worst_online_prefix_member_digest
            .map(|digest| hex(&digest)),
        npi_prefix_worst_online_source_owner_work: npi_prefix_override_plan
            .worst_online_source_work
            .owners,
        npi_prefix_worst_online_source_member_work: npi_prefix_override_plan
            .worst_online_source_work
            .members,
        npi_prefix_worst_online_source_page_work: npi_prefix_override_plan
            .worst_online_source_work
            .pages,
        npi_prefix_worst_online_source_byte_work: npi_prefix_override_plan
            .worst_online_source_work
            .bytes,
        npi_prefix_worst_online_group_npi_member_work: npi_prefix_override_plan
            .worst_online_group_npi_work
            .member_work(),
        npi_prefix_worst_online_group_npi_locator_page_work: npi_prefix_override_plan
            .worst_online_group_npi_work
            .locator_pages,
        npi_prefix_worst_online_group_npi_member_page_work: npi_prefix_override_plan
            .worst_online_group_npi_work
            .member_pages,
        npi_prefix_worst_online_group_npi_byte_work: npi_prefix_override_plan
            .worst_online_group_npi_work
            .byte_work(),
        npi_prefix_worst_online_group_npi_batch_work: npi_prefix_override_plan
            .worst_online_group_npi_work
            .batches,
        maximum_online_source_owner_work: npi_prefix_override_plan.maximum_source_owner_work,
        maximum_online_source_member_work: npi_prefix_override_plan.maximum_source_member_work,
        maximum_online_source_page_work: npi_prefix_override_plan.maximum_source_page_work,
        maximum_online_source_byte_work: npi_prefix_override_plan.maximum_source_byte_work,
        maximum_online_group_npi_member_work: npi_prefix_override_plan
            .maximum_group_npi_member_work,
        maximum_online_group_npi_locator_page_work: npi_prefix_override_plan
            .maximum_group_npi_locator_page_work,
        maximum_online_group_npi_member_page_work: npi_prefix_override_plan
            .maximum_group_npi_member_page_work,
        maximum_online_group_npi_byte_work: npi_prefix_override_plan.maximum_group_npi_byte_work,
        maximum_online_group_npi_batch_work: npi_prefix_override_plan.maximum_group_npi_batch_work,
        empty_incidence_group_count,
        maximum_groups_per_set_computed: 0,
        group_set_expansion_owner_visits,
        group_set_expansion_edge_visits,
        direct_group_set_emission_owner_visits: 0,
        direct_group_set_emission_edge_visits: 0,
        set_group_expansion_owner_visits: 0,
        set_group_expansion_edge_visits: 0,
        single_component_group_fast_path_count,
        multi_component_group_union_count,
        component_tuple_pattern_cache_owner_count: component_tuple_pattern.len() as u64,
        component_tuple_pattern_cache_member_count,
    };
    let npi_prefix_sparse_owner_count = npi_prefix_override_plan.metadata.len() as u64;
    let npi_prefix_sparse_member_count: u64 = npi_prefix_override_plan
        .metadata
        .iter()
        .map(|(_, member_count, _)| u64::from(*member_count))
        .sum();
    let npi_prefix_sparse_raw_bytes = npi_prefix_sparse_member_count
        .checked_mul(4)
        .ok_or(invalid("V4 sparse NPI prefix raw bytes overflow"))?;
    Ok(GraphModel {
        set_base: provider_sets.key_base,
        set_components,
        component_groups,
        component_sets,
        group_components,
        group_npis,
        npi_groups,
        group_globals,
        component_globals,
        npis,
        provider_set_audit_npis,
        set_npi_prefix_overrides: npi_prefix_override_plan.lists,
        provider_set_npi_prefix_override_metadata: npi_prefix_override_plan.metadata,
        npi_prefix_complete_member_count: npi_prefix_override_plan.complete_member_count,
        npi_prefix_complete_encoded_bytes: npi_prefix_override_plan.complete_encoded_bytes,
        npi_prefix_complete_projection_encoded_bytes: npi_prefix_override_plan
            .complete_projection_encoded_bytes,
        npi_prefix_complete_eligible: npi_prefix_override_plan.complete_eligible,
        npi_prefix_sparse_eligible: npi_prefix_override_plan.sparse_eligible,
        npi_prefix_sparse_owner_count,
        npi_prefix_sparse_member_count,
        npi_prefix_sparse_raw_bytes,
        npi_prefix_sparse_projection_encoded_bytes: npi_prefix_override_plan
            .sparse_projection_encoded_bytes,
        group_patterns,
        pattern_groups,
        pattern_sets,
        pattern_digests,
        set_patterns,
        npi_patterns,
        observe,
    })
}
