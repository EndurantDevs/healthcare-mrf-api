use super::*;

pub(super) struct NpiPrefixInputs<'a> {
    pub(super) set_base: u32,
    pub(super) set_components: &'a [Vec<u32>],
    pub(super) component_groups: &'a [Vec<u32>],
    pub(super) set_patterns: &'a [Vec<u32>],
    pub(super) pattern_groups: &'a [Vec<u32>],
    pub(super) group_npis: &'a [Vec<u32>],
}

pub(super) fn group_npi_work_exceeds_limits(
    work: OnlineGroupNpiWork,
    options: &ProviderGraphV4Options,
) -> bool {
    work.member_work() > options.max_online_group_npi_members_per_set as u64
        || work.locator_pages > options.max_online_group_npi_locator_pages_per_set as u64
        || work.member_pages > options.max_online_group_npi_member_pages_per_set as u64
        || work.byte_work() > options.max_online_group_npi_bytes_per_set
        || work.batches > options.max_online_group_npi_batches_per_set as u64
}

pub(super) fn derive_npi_prefix_overrides(
    inputs: NpiPrefixInputs<'_>,
    options: &ProviderGraphV4Options,
    admission: &mut ResourceAdmissionTracker,
) -> ProviderGraphV4Result<NpiPrefixOverridePlan> {
    let NpiPrefixInputs {
        set_base,
        set_components,
        component_groups,
        set_patterns,
        pattern_groups,
        group_npis,
    } = inputs;
    let online_cap = options.max_online_group_keys_per_set;
    let target = options.npi_prefix_target;
    let set_count = set_components.len();
    admission.reserve_projection(
        "complete direct-layout NPI prefix candidate",
        checked_estimated_sum(
            [
                estimated_vec_owner_bytes(set_count)?,
                estimated_vec_owner_bytes(set_count)?,
                (set_count as u64).saturating_mul(16),
            ],
            "resource_admission: NPI prefix override bytes overflow",
        )?,
    )?;
    let mut lists = vec![Vec::new(); set_count];
    let mut metadata = Vec::new();
    let mut groups_to_target = Vec::new();
    let mut total_members = 0usize;
    let mut complete_total_members = 0usize;
    let mut sparse_eligible = true;
    let mut group_unsafe_set_count = 0u64;
    let mut physical_unsafe_set_count = 0u64;
    let mut group_merge_member_visits = 0u64;
    let mut maximum_source_owner_work = 0u64;
    let mut maximum_source_member_work = 0u64;
    let mut maximum_source_page_work = 0u64;
    let mut maximum_source_byte_work = 0u64;
    let mut maximum_group_npi_member_work = 0u64;
    let mut maximum_group_npi_locator_page_work = 0u64;
    let mut maximum_group_npi_member_page_work = 0u64;
    let mut maximum_group_npi_byte_work = 0u64;
    let mut maximum_group_npi_batch_work = 0u64;
    let mut worst_provider_set_key = None;
    let mut worst_groups_to_target = 0u64;
    let mut worst_provider_set_uses_override = false;
    let mut worst_uses_component_fallback = false;
    let mut worst_prefix_members = Vec::new();
    let mut worst_source_work = OnlineSourceWork::default();
    let mut worst_group_npi_work = OnlineGroupNpiWork::default();
    let mut worst_online_owner = None;
    let set_patterns_physical =
        relation_physical_layout("set_patterns", set_base, set_patterns, options)?;
    let set_components_physical =
        relation_physical_layout("set_components", set_base, set_components, options)?;
    let pattern_groups_physical =
        relation_physical_layout("pattern_groups", 0, pattern_groups, options)?;
    let component_groups_physical =
        relation_physical_layout("component_groups", 0, component_groups, options)?;
    let group_npi_physical = group_npi_physical_layout(group_npis, options)?;
    for (set_index, (components, patterns)) in set_components.iter().zip(set_patterns).enumerate() {
        let exact_group_degree = patterns.iter().try_fold(0usize, |total, pattern| {
            total
                .checked_add(pattern_groups[*pattern as usize].len())
                .ok_or(invalid("V4 exact set/group degree overflows"))
        })?;
        let degree_over_cap = exact_group_degree > online_cap;
        let source_work = online_source_work(
            SourceWorkInputs {
                set_index,
                patterns,
                components,
                set_patterns_physical: &set_patterns_physical,
                set_components_physical: &set_components_physical,
                pattern_groups_physical: &pattern_groups_physical,
                component_groups_physical: &component_groups_physical,
                pattern_groups,
                component_groups,
            },
            options,
        )?;
        let owner_key = set_base
            .checked_add(set_index as u32)
            .ok_or(invalid("V4 NPI prefix override owner key overflows"))?;
        let uses_component_fallback = patterns.len() > options.max_set_patterns_per_set;
        let (sources, source_groups) = if patterns.len() <= options.max_set_patterns_per_set {
            (patterns.as_slice(), pattern_groups)
        } else {
            (components.as_slice(), component_groups)
        };
        admission.reserve_scratch_bytes(
            "NPI prefix simulation heap and uniqueness set",
            (sources.len() as u64)
                .saturating_mul(64)
                .saturating_add((target as u64).saturating_mul(32)),
        )?;
        let initial_bounded = ordered_npi_prefix_for_sources(
            sources,
            source_groups,
            group_npis,
            &group_npi_physical,
            options,
            target,
            online_cap,
        )?;
        group_merge_member_visits = group_merge_member_visits
            .checked_add(initial_bounded.source_members_visited)
            .ok_or(invalid("V4 NPI prefix group merge visits overflow"))?;
        let mut exact_discovery = None;
        let effective_target = if initial_bounded.members.len() >= target {
            target
        } else if initial_bounded.source_exhausted {
            initial_bounded.members.len()
        } else {
            let exact = ordered_npi_prefix_for_sources(
                sources,
                source_groups,
                group_npis,
                &group_npi_physical,
                options,
                target,
                usize::MAX,
            )?;
            group_merge_member_visits = group_merge_member_visits
                .checked_add(exact.source_members_visited)
                .ok_or(invalid("V4 NPI prefix group merge visits overflow"))?;
            let discovered_target = if exact.source_exhausted {
                exact.members.len()
            } else {
                target
            };
            exact_discovery = Some(exact);
            discovered_target
        };
        let bounded = if effective_target == target {
            initial_bounded
        } else {
            let adjusted = ordered_npi_prefix_for_sources(
                sources,
                source_groups,
                group_npis,
                &group_npi_physical,
                options,
                effective_target,
                online_cap,
            )?;
            group_merge_member_visits = group_merge_member_visits
                .checked_add(adjusted.source_members_visited)
                .ok_or(invalid("V4 NPI prefix group merge visits overflow"))?;
            adjusted
        };
        if degree_over_cap && effective_target > 0 && bounded.source_exhausted {
            return Err(invalid(
                "V4 factored set/group degree disagrees with merged source groups",
            ));
        }
        let source_work = if effective_target == 0 {
            OnlineSourceWork::default()
        } else {
            source_work
        };
        maximum_source_owner_work = maximum_source_owner_work.max(source_work.owners);
        maximum_source_member_work = maximum_source_member_work.max(source_work.members);
        maximum_source_page_work = maximum_source_page_work.max(source_work.pages);
        maximum_source_byte_work = maximum_source_byte_work.max(source_work.bytes);
        let source_physical_unsafe = source_work.owners
            > options.max_online_source_owners_per_set as u64
            || source_work.members > options.max_online_source_members_per_set as u64
            || source_work.pages > options.max_online_source_pages_per_set as u64
            || source_work.bytes > options.max_online_source_bytes_per_set;
        maximum_group_npi_member_work =
            maximum_group_npi_member_work.max(bounded.group_npi_work.member_work());
        maximum_group_npi_locator_page_work =
            maximum_group_npi_locator_page_work.max(bounded.group_npi_work.locator_pages);
        maximum_group_npi_member_page_work =
            maximum_group_npi_member_page_work.max(bounded.group_npi_work.member_pages);
        maximum_group_npi_byte_work =
            maximum_group_npi_byte_work.max(bounded.group_npi_work.byte_work());
        maximum_group_npi_batch_work =
            maximum_group_npi_batch_work.max(bounded.group_npi_work.batches);
        let physical_unsafe = source_physical_unsafe
            || group_npi_work_exceeds_limits(bounded.group_npi_work, options);
        physical_unsafe_set_count =
            physical_unsafe_set_count.saturating_add(u64::from(physical_unsafe));
        let bounded_complete =
            bounded.members.len() >= effective_target || bounded.source_exhausted;
        group_unsafe_set_count =
            group_unsafe_set_count.saturating_add(u64::from(!bounded_complete));
        if !physical_unsafe && bounded_complete {
            let visited_groups = bounded.unique_groups_visited as u64;
            groups_to_target.push(visited_groups);
            if is_worse_owner(
                worst_provider_set_key,
                online_owner_risk(
                    worst_groups_to_target,
                    worst_source_work,
                    worst_group_npi_work,
                ),
                owner_key,
                online_owner_risk(visited_groups, source_work, bounded.group_npi_work),
            ) {
                worst_provider_set_key = Some(owner_key);
                worst_groups_to_target = visited_groups;
                worst_provider_set_uses_override = false;
                worst_uses_component_fallback = uses_component_fallback;
                worst_prefix_members = bounded.members.clone();
                worst_source_work = source_work;
                worst_group_npi_work = bounded.group_npi_work;
            }
            retain_worst_online_owner(
                &mut worst_online_owner,
                OnlineOwnerDiagnostic {
                    key: owner_key,
                    groups_to_target: visited_groups,
                    groups_to_target_exact: true,
                    uses_component_fallback,
                    group_work_bound: exact_group_degree.min(online_cap) as u64,
                    source_work,
                    group_npi_work: bounded.group_npi_work,
                    prefix_members: Some(bounded.members.clone()),
                },
            );
            admission.reserve_projection(
                "complete direct-layout NPI prefix candidate",
                estimated_u32_capacity_bytes(bounded.members.len())?,
            )?;
            complete_total_members = complete_total_members
                .checked_add(bounded.members.len())
                .ok_or(invalid("V4 complete NPI prefix member count overflows"))?;
            lists[set_index] = bounded.members;
            continue;
        }
        let exact = if bounded_complete {
            bounded
        } else if effective_target == target && exact_discovery.is_some() {
            exact_discovery.expect("exact discovery checked above")
        } else {
            let result = ordered_npi_prefix_for_sources(
                sources,
                source_groups,
                group_npis,
                &group_npi_physical,
                options,
                effective_target,
                usize::MAX,
            )?;
            group_merge_member_visits = group_merge_member_visits
                .checked_add(result.source_members_visited)
                .ok_or(invalid("V4 NPI prefix group merge visits overflow"))?;
            result
        };
        let visited_groups = exact.unique_groups_visited as u64;
        groups_to_target.push(visited_groups);
        maximum_group_npi_member_work =
            maximum_group_npi_member_work.max(exact.group_npi_work.member_work());
        maximum_group_npi_locator_page_work =
            maximum_group_npi_locator_page_work.max(exact.group_npi_work.locator_pages);
        maximum_group_npi_member_page_work =
            maximum_group_npi_member_page_work.max(exact.group_npi_work.member_pages);
        maximum_group_npi_byte_work =
            maximum_group_npi_byte_work.max(exact.group_npi_work.byte_work());
        maximum_group_npi_batch_work =
            maximum_group_npi_batch_work.max(exact.group_npi_work.batches);
        if is_worse_owner(
            worst_provider_set_key,
            online_owner_risk(
                worst_groups_to_target,
                worst_source_work,
                worst_group_npi_work,
            ),
            owner_key,
            online_owner_risk(visited_groups, source_work, exact.group_npi_work),
        ) {
            worst_provider_set_key = Some(owner_key);
            worst_groups_to_target = visited_groups;
            worst_provider_set_uses_override = true;
            worst_uses_component_fallback = uses_component_fallback;
            worst_prefix_members = exact.members.clone();
            worst_source_work = source_work;
            worst_group_npi_work = exact.group_npi_work;
        }
        total_members = total_members
            .checked_add(exact.members.len())
            .ok_or(invalid("V4 NPI prefix override member count overflows"))?;
        let raw_bytes = (total_members as u64)
            .checked_mul(4)
            .ok_or(invalid("V4 NPI prefix override byte count overflows"))?;
        let member_count = invalid_conversion(
            u32::try_from(exact.members.len()),
            "V4 NPI prefix override member count exceeds uint32",
        )?;
        metadata.push((owner_key, member_count, npi_prefix_digest(&exact.members)));
        sparse_eligible = metadata.len() <= options.max_npi_prefix_override_owners
            && raw_bytes <= options.max_npi_prefix_override_bytes;
        admission.reserve_projection(
            "complete direct-layout NPI prefix candidate",
            estimated_u32_capacity_bytes(exact.members.len())?,
        )?;
        complete_total_members = complete_total_members
            .checked_add(exact.members.len())
            .ok_or(invalid("V4 complete NPI prefix member count overflows"))?;
        lists[set_index] = exact.members;
    }
    let worst_online_probe_merge_member_visits = 0u64;
    let worst_prefix_member_digest =
        worst_provider_set_key.map(|_| npi_prefix_digest(&worst_prefix_members));
    let worst_prefix_member_count = worst_prefix_members.len() as u64;
    let worst_online_prefix_members = worst_online_owner
        .as_ref()
        .and_then(|diagnostic| diagnostic.prefix_members.as_ref());
    let worst_online_prefix_member_digest =
        worst_online_prefix_members.map(|members| npi_prefix_digest(members));
    let worst_online_prefix_member_count =
        worst_online_prefix_members.map_or(0, |members| members.len() as u64);
    admission.reserve_projection(
        "complete direct-layout NPI prefix candidate",
        checked_estimated_sum(
            [
                estimated_u32_capacity_bytes(worst_prefix_members.len())?,
                estimated_u32_capacity_bytes(worst_online_prefix_members.map_or(0, Vec::len))?,
            ],
            "resource_admission: NPI prefix override bytes overflow",
        )?,
    )?;
    let encoded_bytes = relation_encoded_bytes(
        &RelationShape {
            relation: "set_npi_prefix_override",
            owner_count: lists.len(),
            member_count: total_members as u64,
        },
        options,
    )?;
    let complete_encoded_bytes = relation_encoded_bytes(
        &RelationShape {
            relation: "set_npi_prefix_override",
            owner_count: lists.len(),
            member_count: complete_total_members as u64,
        },
        options,
    )?;
    let complete_projection_encoded_bytes = complete_encoded_bytes
        .checked_add(dictionary_copy_bytes(&[4, 4, 32], lists.len())?)
        .ok_or(invalid(
            "V4 complete NPI prefix projection byte count overflows",
        ))?;
    let complete_eligible =
        complete_prefix_projection_eligible(complete_projection_encoded_bytes, options);
    let sparse_projection_encoded_bytes = encoded_bytes
        .checked_add(dictionary_copy_bytes(&[4, 4, 32], metadata.len())?)
        .ok_or(invalid(
            "V4 sparse NPI prefix projection byte count overflows",
        ))?;
    let (
        worst_online_provider_set_key,
        worst_online_groups_to_target,
        worst_online_groups_to_target_exact,
        worst_online_uses_component_fallback,
        worst_online_group_work_bound,
        worst_online_source_work,
        worst_online_group_npi_work,
    ) = match worst_online_owner {
        Some(diagnostic) => (
            Some(diagnostic.key),
            diagnostic.groups_to_target,
            diagnostic.groups_to_target_exact,
            diagnostic.uses_component_fallback,
            diagnostic.group_work_bound,
            diagnostic.source_work,
            diagnostic.group_npi_work,
        ),
        None => (
            None,
            0,
            false,
            false,
            0,
            OnlineSourceWork::default(),
            OnlineGroupNpiWork::default(),
        ),
    };
    Ok(NpiPrefixOverridePlan {
        lists,
        metadata,
        groups_to_target,
        encoded_bytes,
        complete_member_count: complete_total_members as u64,
        complete_encoded_bytes,
        complete_projection_encoded_bytes,
        complete_eligible,
        sparse_eligible,
        sparse_projection_encoded_bytes,
        group_unsafe_set_count,
        physical_unsafe_set_count,
        group_merge_member_visits,
        maximum_source_owner_work,
        maximum_source_member_work,
        maximum_source_page_work,
        maximum_source_byte_work,
        maximum_group_npi_member_work,
        maximum_group_npi_locator_page_work,
        maximum_group_npi_member_page_work,
        maximum_group_npi_byte_work,
        maximum_group_npi_batch_work,
        worst_provider_set_key,
        worst_groups_to_target,
        worst_provider_set_uses_override,
        worst_uses_component_fallback,
        worst_prefix_member_count,
        worst_prefix_member_digest,
        worst_source_work,
        worst_group_npi_work,
        worst_online_provider_set_key,
        worst_online_groups_to_target,
        worst_online_groups_to_target_exact,
        worst_online_uses_component_fallback,
        worst_online_group_work_bound,
        worst_online_prefix_member_count,
        worst_online_prefix_member_digest,
        worst_online_source_work,
        worst_online_group_npi_work,
        worst_online_probe_merge_member_visits,
    })
}
