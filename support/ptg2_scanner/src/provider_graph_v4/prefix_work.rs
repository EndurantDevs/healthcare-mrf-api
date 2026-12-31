use super::*;

pub(super) struct OrderedNpiPrefix {
    pub(super) members: Vec<u32>,
    pub(super) unique_groups_visited: usize,
    pub(super) source_members_visited: u64,
    pub(super) source_exhausted: bool,
    pub(super) group_npi_work: OnlineGroupNpiWork,
}

pub(super) struct GroupNpiPhysicalLayout {
    pub(super) regular_member_offsets: Vec<u64>,
    pub(super) heavy_plans: Vec<Option<HeavyBitmapPlan>>,
    pub(super) member_page_bytes: u64,
    pub(super) locator_page_bytes: u64,
    pub(super) members_per_page: u64,
    pub(super) owners_per_locator_page: u64,
}

#[derive(Clone, Copy, Debug, Default)]
pub(super) struct OnlineGroupNpiWork {
    pub(super) relation_members: u64,
    pub(super) dictionary_members: u64,
    pub(super) locator_pages: u64,
    pub(super) member_pages: u64,
    pub(super) relation_bytes: u64,
    pub(super) dictionary_bytes: u64,
    pub(super) batches: u64,
}

impl OnlineGroupNpiWork {
    pub(super) fn member_work(self) -> u64 {
        self.relation_members
            .saturating_add(self.dictionary_members)
    }

    pub(super) fn byte_work(self) -> u64 {
        self.relation_bytes.saturating_add(self.dictionary_bytes)
    }

    fn page_work(self) -> u64 {
        self.locator_pages.saturating_add(self.member_pages)
    }

    fn round_trip_work(self) -> u64 {
        self.batches
            .saturating_add(u64::from(self.dictionary_members > 0))
    }

    fn add_dictionary_members(&mut self, member_count: usize) -> ProviderGraphV4Result<()> {
        let member_count = invalid_conversion(
            u64::try_from(member_count),
            "V4 NPI dictionary member work exceeds uint64",
        )?;
        self.dictionary_members = self
            .dictionary_members
            .checked_add(member_count)
            .ok_or(invalid("V4 NPI dictionary member work overflows"))?;
        self.dictionary_bytes = self
            .dictionary_bytes
            .checked_add(
                member_count
                    .checked_mul(ONLINE_NPI_DICTIONARY_ENTRY_BYTES)
                    .ok_or(invalid("V4 NPI dictionary byte work overflows"))?,
            )
            .ok_or(invalid("V4 NPI dictionary byte work overflows"))?;
        Ok(())
    }

    fn add_batch(&mut self, batch: OnlineGroupNpiWork) -> ProviderGraphV4Result<()> {
        self.relation_members = self
            .relation_members
            .checked_add(batch.relation_members)
            .ok_or(invalid("V4 group-to-NPI member work overflows"))?;
        self.locator_pages = self
            .locator_pages
            .checked_add(batch.locator_pages)
            .ok_or(invalid("V4 group-to-NPI locator-page work overflows"))?;
        self.member_pages = self
            .member_pages
            .checked_add(batch.member_pages)
            .ok_or(invalid("V4 group-to-NPI member-page work overflows"))?;
        self.relation_bytes = self
            .relation_bytes
            .checked_add(batch.relation_bytes)
            .ok_or(invalid("V4 group-to-NPI byte work overflows"))?;
        self.batches = self
            .batches
            .checked_add(batch.batches)
            .ok_or(invalid("V4 group-to-NPI batch work overflows"))?;
        Ok(())
    }
}

pub(super) fn relation_physical_layout(
    relation: &'static str,
    owner_base: u32,
    lists: &[Vec<u32>],
    options: &ProviderGraphV4Options,
) -> ProviderGraphV4Result<GroupNpiPhysicalLayout> {
    let member_page_bytes = aligned_page_bytes(options.member_page_bytes, 4) as u64;
    let locator_page_bytes = aligned_page_bytes(options.locator_page_bytes, LOCATOR_BYTES) as u64;
    let mut regular_member_offsets = Vec::with_capacity(lists.len());
    let mut heavy_plans = Vec::with_capacity(lists.len());
    let mut regular_member_offset = 0u64;
    for (owner_index, members) in lists.iter().enumerate() {
        let owner_offset = invalid_conversion(
            u32::try_from(owner_index),
            "V4 relation owner key exceeds uint32",
        )?;
        let owner_key = owner_base
            .checked_add(owner_offset)
            .ok_or(invalid("V4 relation owner key exceeds uint32"))?;
        let heavy_plan = maybe_heavy_bitmap(relation, owner_key, members, options)?;
        regular_member_offsets.push(regular_member_offset);
        if heavy_plan.is_none() {
            regular_member_offset = regular_member_offset
                .checked_add(members.len() as u64)
                .ok_or(invalid("V4 relation vector offset overflows"))?;
        }
        heavy_plans.push(heavy_plan);
    }
    Ok(GroupNpiPhysicalLayout {
        regular_member_offsets,
        heavy_plans,
        member_page_bytes,
        locator_page_bytes,
        members_per_page: member_page_bytes / 4,
        owners_per_locator_page: locator_page_bytes / LOCATOR_BYTES as u64,
    })
}

pub(super) fn group_npi_physical_layout(
    group_npis: &[Vec<u32>],
    options: &ProviderGraphV4Options,
) -> ProviderGraphV4Result<GroupNpiPhysicalLayout> {
    relation_physical_layout("group_npis_exact", 0, group_npis, options)
}

pub(super) fn heavy_prefix_fragment_count(
    plan: HeavyBitmapPlan,
    members: &[u32],
    prefix_limit: usize,
    page_bytes: usize,
) -> ProviderGraphV4Result<u64> {
    let selected_count = members.len().min(prefix_limit);
    if selected_count == 0 {
        return Ok(0);
    }
    let fragment_content_bytes = page_bytes
        .checked_sub(HEAVY_BITMAP_FRAGMENT_HEADER_BYTES)
        .filter(|value| *value > 0)
        .ok_or(invalid(
            "V4 heavy bitmap page cannot contain its fragment frame",
        ))?;
    let selected_member = members[selected_count - 1];
    let logical_byte_offset = (HEAVY_BITMAP_HEADER_BYTES as u64)
        .checked_add(u64::from(selected_member - plan.member_base) / 8)
        .ok_or(invalid("V4 heavy bitmap prefix offset overflows"))?;
    logical_byte_offset
        .checked_div(fragment_content_bytes as u64)
        .and_then(|fragment| fragment.checked_add(1))
        .ok_or(invalid("V4 heavy bitmap prefix fragment count overflows"))
}

pub(super) fn group_npi_batch_work(
    groups: &[u32],
    group_npis: &[Vec<u32>],
    physical: &GroupNpiPhysicalLayout,
    prefix_limit: usize,
    heavy_page_bytes: usize,
) -> ProviderGraphV4Result<OnlineGroupNpiWork> {
    let mut locator_pages = HashSet::new();
    let mut member_pages = HashSet::new();
    let mut heavy_member_pages = 0u64;
    let mut relation_members = 0u64;
    for group in groups {
        let group_index = *group as usize;
        let members = &group_npis[group_index];
        let selected_count = members.len().min(prefix_limit);
        relation_members = relation_members
            .checked_add(selected_count as u64)
            .ok_or(invalid("V4 group-to-NPI member work overflows"))?;
        if let Some(plan) = physical.heavy_plans[group_index] {
            heavy_member_pages = heavy_member_pages
                .checked_add(heavy_prefix_fragment_count(
                    plan,
                    members,
                    prefix_limit,
                    heavy_page_bytes,
                )?)
                .ok_or(invalid("V4 group-to-NPI member-page work overflows"))?;
            continue;
        }
        locator_pages.insert(u64::from(*group) / physical.owners_per_locator_page);
        if selected_count == 0 {
            continue;
        }
        let first_page = physical.regular_member_offsets[group_index] / physical.members_per_page;
        let last_page = (physical.regular_member_offsets[group_index] + selected_count as u64 - 1)
            / physical.members_per_page;
        member_pages.extend(first_page..=last_page);
    }
    let locator_page_count = locator_pages.len() as u64;
    let member_page_count = (member_pages.len() as u64)
        .checked_add(heavy_member_pages)
        .ok_or(invalid("V4 group-to-NPI member-page work overflows"))?;
    let relation_bytes = locator_page_count
        .checked_mul(physical.locator_page_bytes)
        .and_then(|bytes| {
            member_page_count
                .checked_mul(physical.member_page_bytes)
                .and_then(|member_bytes| bytes.checked_add(member_bytes))
        })
        .ok_or(invalid("V4 group-to-NPI byte work overflows"))?;
    Ok(OnlineGroupNpiWork {
        relation_members,
        locator_pages: locator_page_count,
        member_pages: member_page_count,
        relation_bytes,
        batches: u64::from(!groups.is_empty()),
        ..OnlineGroupNpiWork::default()
    })
}

pub(super) fn ordered_npi_prefix_for_sources(
    sources: &[u32],
    source_groups: &[Vec<u32>],
    group_npis: &[Vec<u32>],
    group_npi_physical: &GroupNpiPhysicalLayout,
    options: &ProviderGraphV4Options,
    target: usize,
    group_limit: usize,
) -> ProviderGraphV4Result<OrderedNpiPrefix> {
    if target == 0 {
        return Ok(OrderedNpiPrefix {
            members: Vec::new(),
            unique_groups_visited: 0,
            source_members_visited: 0,
            source_exhausted: true,
            group_npi_work: OnlineGroupNpiWork::default(),
        });
    }
    let mut selected = Vec::with_capacity(target);
    let mut seen = HashSet::with_capacity(target);
    let mut heap = BinaryHeap::new();
    for (source_position, source) in sources.iter().copied().enumerate() {
        if let Some(group) = source_groups[source as usize].first().copied() {
            heap.push(Reverse((group, source_position, 0usize)));
        }
    }
    let mut previous_group = None;
    let mut unique_groups_visited = 0usize;
    let mut source_members_visited = 0u64;
    let mut group_npi_work = OnlineGroupNpiWork::default();
    let group_batch_size = options.online_group_npi_batch_size.min(target).max(1);
    while !heap.is_empty() && unique_groups_visited < group_limit {
        let mut group_batch = Vec::with_capacity(group_batch_size);
        while group_batch.len() < group_batch_size
            && unique_groups_visited + group_batch.len() < group_limit
        {
            let Some(Reverse((group, source_position, member_position))) = heap.pop() else {
                break;
            };
            source_members_visited = source_members_visited
                .checked_add(1)
                .ok_or(invalid("V4 NPI prefix group merge visits overflow"))?;
            let source = sources[source_position] as usize;
            let next_position = member_position + 1;
            if let Some(next_group) = source_groups[source].get(next_position).copied() {
                heap.push(Reverse((next_group, source_position, next_position)));
            }
            if previous_group == Some(group) {
                continue;
            }
            previous_group = Some(group);
            group_batch.push(group);
        }
        if group_batch.is_empty() {
            continue;
        }
        group_npi_work.add_batch(group_npi_batch_work(
            &group_batch,
            group_npis,
            group_npi_physical,
            target,
            options.member_page_bytes,
        )?)?;
        for group in group_batch {
            unique_groups_visited += 1;
            for npi in &group_npis[group as usize] {
                if seen.insert(*npi) {
                    selected.push(*npi);
                    if selected.len() >= target {
                        group_npi_work.add_dictionary_members(selected.len())?;
                        return Ok(OrderedNpiPrefix {
                            members: selected,
                            unique_groups_visited,
                            source_members_visited,
                            source_exhausted: heap.is_empty(),
                            group_npi_work,
                        });
                    }
                }
            }
        }
    }
    if heap.is_empty() {
        group_npi_work.add_dictionary_members(selected.len())?;
    }
    Ok(OrderedNpiPrefix {
        members: selected,
        unique_groups_visited,
        source_members_visited,
        source_exhausted: heap.is_empty(),
        group_npi_work,
    })
}

pub(super) fn npi_prefix_digest(npi_keys: &[u32]) -> [u8; 32] {
    let mut hasher = Sha256::new();
    hasher.update(NPI_PREFIX_HASH_DOMAIN);
    hasher.update((npi_keys.len() as u64).to_be_bytes());
    for npi_key in npi_keys {
        hasher.update(npi_key.to_be_bytes());
    }
    hasher.finalize().into()
}

pub(super) fn nearest_rank(sorted_values: &[u64], percentile: usize) -> u64 {
    if sorted_values.is_empty() {
        return 0;
    }
    let rank = sorted_values
        .len()
        .saturating_mul(percentile)
        .saturating_add(99)
        / 100;
    sorted_values[rank.saturating_sub(1).min(sorted_values.len() - 1)]
}

pub(super) struct NpiPrefixOverridePlan {
    pub(super) lists: Vec<Vec<u32>>,
    pub(super) metadata: Vec<(u32, u32, [u8; 32])>,
    pub(super) groups_to_target: Vec<u64>,
    pub(super) encoded_bytes: u64,
    pub(super) complete_member_count: u64,
    pub(super) complete_encoded_bytes: u64,
    pub(super) complete_projection_encoded_bytes: u64,
    pub(super) complete_eligible: bool,
    pub(super) sparse_eligible: bool,
    pub(super) sparse_projection_encoded_bytes: u64,
    pub(super) group_unsafe_set_count: u64,
    pub(super) physical_unsafe_set_count: u64,
    pub(super) group_merge_member_visits: u64,
    pub(super) worst_online_probe_merge_member_visits: u64,
    pub(super) maximum_source_owner_work: u64,
    pub(super) maximum_source_member_work: u64,
    pub(super) maximum_source_page_work: u64,
    pub(super) maximum_source_byte_work: u64,
    pub(super) maximum_group_npi_member_work: u64,
    pub(super) maximum_group_npi_locator_page_work: u64,
    pub(super) maximum_group_npi_member_page_work: u64,
    pub(super) maximum_group_npi_byte_work: u64,
    pub(super) maximum_group_npi_batch_work: u64,
    pub(super) worst_provider_set_key: Option<u32>,
    pub(super) worst_groups_to_target: u64,
    pub(super) worst_provider_set_uses_override: bool,
    pub(super) worst_uses_component_fallback: bool,
    pub(super) worst_prefix_member_count: u64,
    pub(super) worst_prefix_member_digest: Option<[u8; 32]>,
    pub(super) worst_source_work: OnlineSourceWork,
    pub(super) worst_group_npi_work: OnlineGroupNpiWork,
    pub(super) worst_online_provider_set_key: Option<u32>,
    pub(super) worst_online_groups_to_target: u64,
    pub(super) worst_online_groups_to_target_exact: bool,
    pub(super) worst_online_uses_component_fallback: bool,
    pub(super) worst_online_group_work_bound: u64,
    pub(super) worst_online_prefix_member_count: u64,
    pub(super) worst_online_prefix_member_digest: Option<[u8; 32]>,
    pub(super) worst_online_source_work: OnlineSourceWork,
    pub(super) worst_online_group_npi_work: OnlineGroupNpiWork,
}

#[derive(Clone, Copy, Debug, Default)]
pub(super) struct OnlineSourceWork {
    pub(super) owners: u64,
    pub(super) members: u64,
    pub(super) pages: u64,
    pub(super) bytes: u64,
}

pub(super) type OnlineOwnerRisk = (u64, u64, u64, u64, u64, u64, u64);

pub(super) fn is_worse_owner(
    current_key: Option<u32>,
    current_risk: OnlineOwnerRisk,
    candidate_key: u32,
    candidate_risk: OnlineOwnerRisk,
) -> bool {
    candidate_risk > current_risk
        || (candidate_risk == current_risk && current_key.is_none_or(|key| candidate_key < key))
}

pub(super) fn online_owner_risk(
    group_bound: u64,
    source_work: OnlineSourceWork,
    group_npi_work: OnlineGroupNpiWork,
) -> OnlineOwnerRisk {
    (
        group_npi_work.round_trip_work(),
        source_work.bytes.saturating_add(group_npi_work.byte_work()),
        source_work.pages.saturating_add(group_npi_work.page_work()),
        source_work
            .members
            .saturating_add(group_npi_work.member_work()),
        group_npi_work.batches,
        group_bound,
        source_work.owners,
    )
}

pub(super) struct OnlineOwnerDiagnostic {
    pub(super) key: u32,
    pub(super) groups_to_target: u64,
    pub(super) groups_to_target_exact: bool,
    pub(super) uses_component_fallback: bool,
    pub(super) group_work_bound: u64,
    pub(super) source_work: OnlineSourceWork,
    pub(super) group_npi_work: OnlineGroupNpiWork,
    pub(super) prefix_members: Option<Vec<u32>>,
}

impl OnlineOwnerDiagnostic {
    fn risk(&self) -> OnlineOwnerRisk {
        online_owner_risk(self.group_work_bound, self.source_work, self.group_npi_work)
    }
}

pub(super) fn retain_worst_online_owner(
    current: &mut Option<OnlineOwnerDiagnostic>,
    candidate: OnlineOwnerDiagnostic,
) {
    let should_replace = current.as_ref().is_none_or(|existing| {
        is_worse_owner(
            Some(existing.key),
            existing.risk(),
            candidate.key,
            candidate.risk(),
        )
    });
    if should_replace {
        *current = Some(candidate);
    }
}

pub(super) fn pages_for_member_range(offset: u64, count: usize, members_per_page: u64) -> u64 {
    if count == 0 {
        return 0;
    }
    let first = offset / members_per_page;
    let last = (offset + count as u64 - 1) / members_per_page;
    last - first + 1
}

pub(super) fn pages_for_owner_prefixes(
    owners: &[u32],
    lists: &[Vec<u32>],
    offsets: &[u64],
    prefix_limit: usize,
    members_per_page: u64,
) -> u64 {
    let mut pages = 0u64;
    let mut previous_last_page: Option<u64> = None;
    for owner in owners {
        let owner_index = *owner as usize;
        let count = lists[owner_index].len().min(prefix_limit);
        if count == 0 {
            continue;
        }
        let first_page = offsets[owner_index] / members_per_page;
        let last_page = (offsets[owner_index] + count as u64 - 1) / members_per_page;
        let new_first = previous_last_page
            .map(|previous| first_page.max(previous.saturating_add(1)))
            .unwrap_or(first_page);
        if new_first <= last_page {
            pages = pages.saturating_add(last_page - new_first + 1);
        }
        previous_last_page = Some(
            previous_last_page
                .map(|previous| previous.max(last_page))
                .unwrap_or(last_page),
        );
    }
    pages
}

pub(super) fn locator_pages_for_owners(owners: &[u32], owners_per_page: u64) -> u64 {
    let mut previous = None;
    let mut pages = 0u64;
    for owner in owners {
        let page = u64::from(*owner) / owners_per_page;
        if previous != Some(page) {
            pages = pages.saturating_add(1);
            previous = Some(page);
        }
    }
    pages
}
