// Licensed under the HealthPorta Non-Commercial License (see LICENSE).

use super::*;

pub(super) struct SourceWorkInputs<'a> {
    pub(super) set_index: usize,
    pub(super) patterns: &'a [u32],
    pub(super) components: &'a [u32],
    pub(super) set_patterns_physical: &'a GroupNpiPhysicalLayout,
    pub(super) set_components_physical: &'a GroupNpiPhysicalLayout,
    pub(super) pattern_groups_physical: &'a GroupNpiPhysicalLayout,
    pub(super) component_groups_physical: &'a GroupNpiPhysicalLayout,
    pub(super) pattern_groups: &'a [Vec<u32>],
    pub(super) component_groups: &'a [Vec<u32>],
}

fn single_owner_prefix_pages(
    owner_index: usize,
    members: &[u32],
    physical: &GroupNpiPhysicalLayout,
    prefix_limit: usize,
    heavy_page_bytes: usize,
) -> ProviderGraphV4Result<(u64, u64)> {
    let selected_count = members.len().min(prefix_limit);
    if let Some(plan) = physical.heavy_plans[owner_index] {
        return Ok((
            0,
            heavy_prefix_fragment_count(plan, members, selected_count, heavy_page_bytes)?,
        ));
    }
    Ok((
        1,
        pages_for_member_range(
            physical.regular_member_offsets[owner_index],
            selected_count,
            physical.members_per_page,
        ),
    ))
}

pub(super) fn physical_owner_prefix_pages(
    owners: &[u32],
    lists: &[Vec<u32>],
    physical: &GroupNpiPhysicalLayout,
    prefix_limit: usize,
    heavy_page_bytes: usize,
) -> ProviderGraphV4Result<(u64, u64)> {
    let mut regular_owners = Vec::new();
    let mut heavy_member_pages = 0u64;
    for owner in owners {
        let owner_index = *owner as usize;
        if let Some(plan) = physical.heavy_plans[owner_index] {
            heavy_member_pages = heavy_member_pages.saturating_add(heavy_prefix_fragment_count(
                plan,
                &lists[owner_index],
                prefix_limit,
                heavy_page_bytes,
            )?);
        } else {
            regular_owners.push(*owner);
        }
    }
    let locator_pages = locator_pages_for_owners(&regular_owners, physical.owners_per_locator_page);
    let regular_member_pages = pages_for_owner_prefixes(
        &regular_owners,
        lists,
        &physical.regular_member_offsets,
        prefix_limit,
        physical.members_per_page,
    );
    Ok((
        locator_pages,
        regular_member_pages.saturating_add(heavy_member_pages),
    ))
}

pub(super) fn online_source_work(
    inputs: SourceWorkInputs<'_>,
    options: &ProviderGraphV4Options,
) -> ProviderGraphV4Result<OnlineSourceWork> {
    let member_page_bytes = aligned_page_bytes(options.member_page_bytes, 4);
    let locator_page_bytes = aligned_page_bytes(options.locator_page_bytes, LOCATOR_BYTES);
    let is_pattern_path = inputs.patterns.len() <= options.max_set_patterns_per_set;
    let (sources, source_groups, source_physical) = if is_pattern_path {
        (
            inputs.patterns,
            inputs.pattern_groups,
            inputs.pattern_groups_physical,
        )
    } else {
        (
            inputs.components,
            inputs.component_groups,
            inputs.component_groups_physical,
        )
    };
    let first_pattern_limit = options.max_set_patterns_per_set.saturating_add(1);
    let (mut locator_pages, mut member_pages) = single_owner_prefix_pages(
        inputs.set_index,
        inputs.patterns,
        inputs.set_patterns_physical,
        first_pattern_limit,
        member_page_bytes,
    )?;
    let mut owners = 1u64 + sources.len() as u64;
    let mut members = inputs.patterns.len().min(first_pattern_limit) as u64;
    if !is_pattern_path {
        let (comp_loc, comp_mem) = single_owner_prefix_pages(
            inputs.set_index,
            inputs.components,
            inputs.set_components_physical,
            inputs.components.len(),
            member_page_bytes,
        )?;
        locator_pages = locator_pages.saturating_add(comp_loc);
        member_pages = member_pages.saturating_add(comp_mem);
        owners = owners.saturating_add(1);
        members = members.saturating_add(inputs.components.len() as u64);
    }
    let group_prefix_limit = options.max_online_group_keys_per_set.saturating_add(1);
    let (hop_loc, hop_mem) = physical_owner_prefix_pages(
        sources,
        source_groups,
        source_physical,
        group_prefix_limit,
        member_page_bytes,
    )?;
    locator_pages = locator_pages.saturating_add(hop_loc);
    member_pages = member_pages.saturating_add(hop_mem);
    members = sources.iter().fold(members, |total, source| {
        total.saturating_add(
            source_groups[*source as usize]
                .len()
                .min(group_prefix_limit) as u64,
        )
    });
    let pages = locator_pages.saturating_add(member_pages);
    let bytes = locator_pages
        .saturating_mul(locator_page_bytes as u64)
        .saturating_add(member_pages.saturating_mul(member_page_bytes as u64));
    Ok(OnlineSourceWork {
        owners,
        members,
        pages,
        bytes,
    })
}

fn append_direct_ineligibility_reasons(
    model: &GraphModel,
    direct_inferred_taxonomy: &V4InferredTaxonomyProjection,
    options: &ProviderGraphV4Options,
    reasons: &mut Vec<String>,
) {
    if !model.npi_prefix_complete_eligible {
        let observed = model.npi_prefix_complete_projection_encoded_bytes;
        if observed > options.max_npi_prefix_override_bytes {
            reasons.push(format!(
                "direct:npi_prefix_complete_projection_encoded_bytes={observed} > max_npi_prefix_override_bytes={}",
                options.max_npi_prefix_override_bytes
            ));
        }
        if let Some(limit) = options.max_estimated_model_bytes
            && observed > limit
        {
            reasons.push(format!(
                "direct:npi_prefix_complete_projection_encoded_bytes={observed} > max_estimated_model_bytes={limit}"
            ));
        }
    }
    if !direct_inferred_taxonomy.eligible {
        if let Some(rejection) = &direct_inferred_taxonomy.rejection {
            reasons.push(format!(
                "direct:inferred_taxonomy({}) observed={} > cap={}",
                rejection.reason, rejection.observed_count, rejection.cap
            ));
        } else {
            reasons.push("direct:inferred_taxonomy=ineligible".to_string());
        }
    }
}

fn append_pattern_ineligibility_reasons(
    model: &GraphModel,
    observe: &V4ObserveCounters,
    pattern_inferred_taxonomy: &V4InferredTaxonomyProjection,
    options: &ProviderGraphV4Options,
    reasons: &mut Vec<String>,
) {
    if observe.unsafe_pattern_component_set_count > 0 {
        reasons.push(format!(
            "pattern:unsafe_pattern_component_set_count={} (maximum_components_per_pattern_overflow_set={} > max_set_components_per_fallback_set={})",
            observe.unsafe_pattern_component_set_count,
            observe.maximum_components_per_pattern_overflow_set,
            options.max_set_components_per_fallback_set
        ));
    }
    if !model.npi_prefix_sparse_eligible {
        if model.npi_prefix_sparse_owner_count > options.max_npi_prefix_override_owners as u64 {
            reasons.push(format!(
                "pattern:npi_prefix_sparse_owner_count={} > max_npi_prefix_override_owners={}",
                model.npi_prefix_sparse_owner_count, options.max_npi_prefix_override_owners
            ));
        }
        if model.npi_prefix_sparse_raw_bytes > options.max_npi_prefix_override_bytes {
            reasons.push(format!(
                "pattern:npi_prefix_sparse_raw_bytes={} > max_npi_prefix_override_bytes={}",
                model.npi_prefix_sparse_raw_bytes, options.max_npi_prefix_override_bytes
            ));
        }
    }
    if !pattern_inferred_taxonomy.eligible {
        if let Some(rejection) = &pattern_inferred_taxonomy.rejection {
            reasons.push(format!(
                "pattern:inferred_taxonomy({}) observed={} > cap={}",
                rejection.reason, rejection.observed_count, rejection.cap
            ));
        } else {
            reasons.push("pattern:inferred_taxonomy=ineligible".to_string());
        }
    }
}

pub(super) fn dual_ineligibility_summary(
    model: &GraphModel,
    observe: &V4ObserveCounters,
    direct_inferred_taxonomy: &V4InferredTaxonomyProjection,
    pattern_inferred_taxonomy: &V4InferredTaxonomyProjection,
    options: &ProviderGraphV4Options,
) -> String {
    let mut reasons = Vec::new();
    append_direct_ineligibility_reasons(model, direct_inferred_taxonomy, options, &mut reasons);
    append_pattern_ineligibility_reasons(
        model,
        observe,
        pattern_inferred_taxonomy,
        options,
        &mut reasons,
    );
    if reasons.is_empty() {
        "V4 graph has no bounded complete online representation".to_string()
    } else {
        format!(
            "V4 graph has no bounded complete online representation: {}",
            reasons.join("; ")
        )
    }
}
