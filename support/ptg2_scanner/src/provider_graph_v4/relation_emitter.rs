use super::*;

pub(super) struct RelationEmitter<'a> {
    pub(super) relation: &'static str,
    pub(super) member_object_kind: String,
    pub(super) locator_object_kind: String,
    pub(super) owner_base: u32,
    pub(super) expected_owner_count: usize,
    pub(super) member_page_bytes: usize,
    pub(super) locator_page_bytes: usize,
    pub(super) locator_owner_span: u32,
    pub(super) cas: &'a mut CasBlockWriter,
    pub(super) member_payload: Vec<u8>,
    pub(super) locator_payload: Vec<u8>,
    pub(super) next_owner_index: usize,
    pub(super) logical_member_count: u64,
    pub(super) vector_member_count: u64,
    pub(super) member_block_count: u64,
    pub(super) locator_block_count: u64,
    pub(super) current_member_page_offset: u64,
    pub(super) current_locator_page_base: u32,
}

impl<'a> RelationEmitter<'a> {
    pub(super) fn new(
        relation: &'static str,
        owner_base: u32,
        owner_count: usize,
        cas: &'a mut CasBlockWriter,
        options: &ProviderGraphV4Options,
    ) -> ProviderGraphV4Result<Self> {
        let member_page_bytes = aligned_page_bytes(options.member_page_bytes, 4);
        let locator_page_bytes = aligned_page_bytes(options.locator_page_bytes, LOCATOR_BYTES);
        if member_page_bytes == 0 || locator_page_bytes == 0 {
            return Err(invalid("V4 relation page alignment produced an empty page"));
        }
        Ok(Self {
            relation,
            member_object_kind: member_kind(relation),
            locator_object_kind: locator_kind(relation),
            owner_base,
            expected_owner_count: owner_count,
            member_page_bytes,
            locator_page_bytes,
            locator_owner_span: (locator_page_bytes / LOCATOR_BYTES) as u32,
            cas,
            member_payload: Vec::with_capacity(member_page_bytes),
            locator_payload: Vec::with_capacity(locator_page_bytes),
            next_owner_index: 0,
            logical_member_count: 0,
            vector_member_count: 0,
            member_block_count: 0,
            locator_block_count: 0,
            current_member_page_offset: 0,
            current_locator_page_base: owner_base,
        })
    }

    pub(super) fn push_owner(
        &mut self,
        members: &[u32],
        replace_with_bitmap: bool,
    ) -> ProviderGraphV4Result<()> {
        if members.windows(2).any(|pair| pair[0] >= pair[1]) {
            return Err(invalid(format!(
                "V4 {} members must be sorted and unique",
                self.relation
            )));
        }
        self.push_owner_unchecked_order(members, replace_with_bitmap)
    }

    pub(super) fn push_ordered_owner(&mut self, members: &[u32]) -> ProviderGraphV4Result<()> {
        let unique_count = members.iter().copied().collect::<HashSet<_>>().len();
        if unique_count != members.len() {
            return Err(invalid(format!(
                "V4 {} ordered members must be unique",
                self.relation
            )));
        }
        self.push_owner_unchecked_order(members, false)
    }

    fn push_owner_unchecked_order(
        &mut self,
        members: &[u32],
        replace_with_bitmap: bool,
    ) -> ProviderGraphV4Result<()> {
        if self.next_owner_index >= self.expected_owner_count {
            return Err(invalid(format!(
                "V4 {} received more owners than declared",
                self.relation
            )));
        }
        self.logical_member_count = self
            .logical_member_count
            .checked_add(members.len() as u64)
            .ok_or(invalid("V4 logical relation member count overflows"))?;
        let offset = self.vector_member_count;
        if !replace_with_bitmap {
            for member in members {
                if self.member_payload.len() + 4 > self.member_page_bytes {
                    self.flush_member_page()?;
                }
                self.member_payload.extend_from_slice(&member.to_le_bytes());
                self.vector_member_count = self
                    .vector_member_count
                    .checked_add(1)
                    .ok_or(invalid("V4 vector relation member count overflows"))?;
            }
        }
        if self.locator_payload.len() + LOCATOR_BYTES > self.locator_page_bytes {
            self.flush_locator_page()?;
        }
        self.locator_payload
            .extend_from_slice(&offset.to_le_bytes());
        self.locator_payload.extend_from_slice(
            &invalid_conversion(
                u32::try_from(if replace_with_bitmap {
                    0
                } else {
                    members.len()
                }),
                "V4 one-owner member count exceeds uint32",
            )?
            .to_le_bytes(),
        );
        self.next_owner_index += 1;
        Ok(())
    }

    pub(super) fn emit_heavy_bitmap_streamed(
        &mut self,
        plan: HeavyBitmapPlan,
        members: &[u32],
        page_bytes: usize,
    ) -> ProviderGraphV4Result<V4HeavyBitmapSummary> {
        if plan.relation != self.relation
            || plan.member_count != members.len() as u64
            || members.first().copied() != Some(plan.member_base)
        {
            return Err(invalid(
                "V4 heavy bitmap plan differs from its relation owner",
            ));
        }
        let mut header = [0u8; HEAVY_BITMAP_HEADER_BYTES];
        header[..8].copy_from_slice(b"PTG2V4BM");
        header[8..12].copy_from_slice(&plan.owner_key.to_le_bytes());
        header[12..16].copy_from_slice(&plan.member_base.to_le_bytes());
        header[16..20].copy_from_slice(
            &invalid_conversion(
                u32::try_from(plan.member_span),
                "V4 heavy bitmap span exceeds uint32",
            )?
            .to_le_bytes(),
        );
        header[20..24].copy_from_slice(
            &invalid_conversion(
                u32::try_from(plan.member_count),
                "V4 heavy bitmap member count exceeds uint32",
            )?
            .to_le_bytes(),
        );

        let logical_byte_count = invalid_conversion(
            usize::try_from(plan.logical_byte_count),
            "V4 heavy bitmap exceeds addressable output",
        )?;
        let fragment_content_bytes = page_bytes
            .checked_sub(HEAVY_BITMAP_FRAGMENT_HEADER_BYTES)
            .filter(|value| *value > 0)
            .ok_or(invalid(
                "V4 heavy bitmap page cannot contain its fragment frame",
            ))?;
        let object_kind = heavy_bitmap_kind(plan.relation);
        let mut payload = Vec::with_capacity(page_bytes);
        let mut logical_offset = 0usize;
        let mut physical_raw_byte_count = 0u64;
        let mut fragment = 0usize;
        let mut member_index = 0usize;
        while logical_offset < logical_byte_count {
            let logical_end = logical_offset
                .checked_add(fragment_content_bytes)
                .map(|end| end.min(logical_byte_count))
                .ok_or(invalid("V4 heavy bitmap fragment boundary overflows"))?;
            payload.clear();
            payload.resize(
                HEAVY_BITMAP_FRAGMENT_HEADER_BYTES + logical_end - logical_offset,
                0,
            );

            let header_start = logical_offset.min(HEAVY_BITMAP_HEADER_BYTES);
            let header_end = logical_end.min(HEAVY_BITMAP_HEADER_BYTES);
            if header_start < header_end {
                payload[HEAVY_BITMAP_FRAGMENT_HEADER_BYTES
                    ..HEAVY_BITMAP_FRAGMENT_HEADER_BYTES + header_end - header_start]
                    .copy_from_slice(&header[header_start..header_end]);
            }

            let mut fragment_member_count = 0u64;
            while let Some(member) = members.get(member_index).copied() {
                let relative = u64::from(member - plan.member_base);
                let raw_byte_offset = (HEAVY_BITMAP_HEADER_BYTES as u64)
                    .checked_add(relative / 8)
                    .ok_or(invalid("V4 heavy bitmap member offset overflows"))?;
                let raw_byte_offset = invalid_conversion(
                    usize::try_from(raw_byte_offset),
                    "V4 heavy bitmap member offset exceeds addressable output",
                )?;
                if raw_byte_offset >= logical_end {
                    break;
                }
                if raw_byte_offset < logical_offset {
                    return Err(invalid("V4 heavy bitmap members are not sorted and unique"));
                }
                payload[HEAVY_BITMAP_FRAGMENT_HEADER_BYTES + raw_byte_offset - logical_offset] |=
                    1 << (relative % 8);
                fragment_member_count = fragment_member_count
                    .checked_add(1)
                    .ok_or(invalid("V4 heavy bitmap fragment count overflows"))?;
                member_index += 1;
            }
            payload[..8].copy_from_slice(HEAVY_BITMAP_FRAGMENT_MAGIC);
            payload[8..12].copy_from_slice(&plan.owner_key.to_le_bytes());
            payload[12..16].copy_from_slice(&plan.member_base.to_le_bytes());
            payload[16..20].copy_from_slice(
                &invalid_conversion(
                    u32::try_from(plan.member_span),
                    "V4 heavy bitmap span exceeds uint32",
                )?
                .to_le_bytes(),
            );
            payload[20..24].copy_from_slice(
                &invalid_conversion(
                    u32::try_from(plan.member_count),
                    "V4 heavy bitmap member count exceeds uint32",
                )?
                .to_le_bytes(),
            );
            payload[24..28].copy_from_slice(
                &invalid_conversion(
                    u32::try_from(fragment),
                    "V4 heavy bitmap fragment exceeds uint32",
                )?
                .to_le_bytes(),
            );
            payload[28..32].copy_from_slice(
                &invalid_conversion(
                    u32::try_from(fragment_member_count),
                    "V4 heavy bitmap fragment member count exceeds uint32",
                )?
                .to_le_bytes(),
            );

            self.cas.write_block(
                &object_kind,
                i64::from(plan.owner_key),
                invalid_conversion(
                    i32::try_from(fragment),
                    "V4 heavy bitmap fragment exceeds int32",
                )?,
                fragment_member_count,
                &payload,
                BlockCoordinateMetadata {
                    owner_key: Some(plan.owner_key),
                    member_base: Some(plan.member_base),
                    member_span: Some(plan.member_span),
                    ..BlockCoordinateMetadata::default()
                },
            )?;
            physical_raw_byte_count = physical_raw_byte_count
                .checked_add(payload.len() as u64)
                .ok_or(invalid("V4 heavy bitmap physical byte count overflows"))?;
            logical_offset = logical_end;
            fragment = fragment
                .checked_add(1)
                .ok_or(invalid("V4 heavy bitmap fragment count overflows"))?;
        }
        if member_index != members.len() {
            return Err(invalid(
                "V4 heavy bitmap did not consume every sorted member",
            ));
        }
        if physical_raw_byte_count != plan.raw_byte_count {
            return Err(invalid(
                "V4 heavy bitmap physical framing differs from its plan",
            ));
        }
        let block_count = invalid_conversion(
            u64::try_from(fragment),
            "V4 heavy bitmap block count exceeds uint64",
        )?;
        Ok(V4HeavyBitmapSummary {
            relation: plan.relation.to_owned(),
            object_kind,
            owner_key: plan.owner_key,
            member_count: plan.member_count,
            member_base: plan.member_base,
            member_span: plan.member_span,
            raw_byte_count: plan.raw_byte_count,
            vector_byte_count: plan.vector_byte_count,
            saved_decode_bytes: plan.vector_byte_count.saturating_sub(plan.raw_byte_count),
            block_count,
        })
    }

    pub(super) fn flush_member_page(&mut self) -> ProviderGraphV4Result<()> {
        if self.member_payload.is_empty() {
            return Ok(());
        }
        let entry_count = (self.member_payload.len() / 4) as u64;
        let block_key = invalid_conversion(
            i64::try_from(self.current_member_page_offset),
            "V4 member page offset exceeds PostgreSQL bigint",
        )?;
        self.cas.write_block(
            &self.member_object_kind,
            block_key,
            0,
            entry_count,
            &self.member_payload,
            BlockCoordinateMetadata {
                member_offset: Some(self.current_member_page_offset),
                ..BlockCoordinateMetadata::default()
            },
        )?;
        self.current_member_page_offset = self
            .current_member_page_offset
            .checked_add(entry_count)
            .ok_or(invalid("V4 member page offset overflows"))?;
        self.member_block_count += 1;
        self.member_payload.clear();
        Ok(())
    }

    pub(super) fn flush_locator_page(&mut self) -> ProviderGraphV4Result<()> {
        if self.locator_payload.is_empty() {
            return Ok(());
        }
        let owner_count = (self.locator_payload.len() / LOCATOR_BYTES) as u32;
        self.cas.write_block(
            &self.locator_object_kind,
            i64::from(self.current_locator_page_base),
            0,
            u64::from(owner_count),
            &self.locator_payload,
            BlockCoordinateMetadata {
                owner_base: Some(self.current_locator_page_base),
                owner_count: Some(owner_count),
                ..BlockCoordinateMetadata::default()
            },
        )?;
        self.current_locator_page_base = self
            .current_locator_page_base
            .checked_add(owner_count)
            .ok_or(invalid("V4 locator page owner base overflows"))?;
        self.locator_block_count += 1;
        self.locator_payload.clear();
        Ok(())
    }

    pub(super) fn finish(mut self) -> ProviderGraphV4Result<V4RelationSummary> {
        if self.next_owner_index != self.expected_owner_count {
            return Err(invalid(format!(
                "V4 {} emitted {} owners, expected {}",
                self.relation, self.next_owner_index, self.expected_owner_count
            )));
        }
        self.flush_member_page()?;
        self.flush_locator_page()?;
        let raw_vector_bytes = self
            .vector_member_count
            .checked_mul(4)
            .ok_or(invalid("V4 relation raw member bytes overflow"))?;
        let raw_locator_bytes = (self.expected_owner_count as u64)
            .checked_mul(LOCATOR_BYTES as u64)
            .ok_or(invalid("V4 relation raw locator bytes overflow"))?;
        let encoded_byte_count = paged_encoded_bytes(
            &self.member_object_kind,
            raw_vector_bytes,
            self.member_page_bytes,
        )?
        .checked_add(paged_encoded_bytes(
            &self.locator_object_kind,
            raw_locator_bytes,
            self.locator_page_bytes,
        )?)
        .ok_or(invalid("V4 relation encoded byte count overflows"))?;
        Ok(V4RelationSummary {
            relation: self.relation.to_owned(),
            member_object_kind: self.member_object_kind,
            locator_object_kind: self.locator_object_kind,
            owner_base: self.owner_base,
            owner_count: self.expected_owner_count as u64,
            logical_member_count: self.logical_member_count,
            vector_member_count: self.vector_member_count,
            member_width: 4,
            member_page_bytes: self.member_page_bytes as u64,
            locator_page_bytes: self.locator_page_bytes as u64,
            locator_owner_span: self.locator_owner_span,
            member_block_count: self.member_block_count,
            locator_block_count: self.locator_block_count,
            raw_vector_bytes,
            raw_locator_bytes,
            encoded_byte_count,
        })
    }
}

pub(super) struct RelationEmissionProgress<'a> {
    pub(super) done: u64,
    pub(super) total: u64,
    pub(super) admission: &'a mut ResourceAdmissionTracker,
}

impl<'a> RelationEmissionProgress<'a> {
    pub(super) fn new(
        total: u64,
        admission: &'a mut ResourceAdmissionTracker,
        progress: &mut ProgressReporter<'_>,
    ) -> Self {
        progress.periodic("emit_relations", 0, total, "owners");
        Self {
            done: 0,
            total,
            admission,
        }
    }

    pub(super) fn owner(
        &mut self,
        progress: &mut ProgressReporter<'_>,
    ) -> ProviderGraphV4Result<()> {
        self.done = self
            .done
            .checked_add(1)
            .ok_or(invalid("V4 emitted owner progress overflows"))?;
        progress.periodic("emit_relations", self.done, self.total, "owners");
        Ok(())
    }
}

pub(super) struct RelationListSpec<'a> {
    pub(super) relation: &'static str,
    pub(super) owner_base: u32,
    pub(super) lists: &'a [Vec<u32>],
}

pub(super) fn emit_relation_lists(
    cas: &mut CasBlockWriter,
    spec: RelationListSpec<'_>,
    options: &ProviderGraphV4Options,
    bitmaps: &mut Vec<V4HeavyBitmapSummary>,
    emission: &mut RelationEmissionProgress<'_>,
    progress: &mut ProgressReporter<'_>,
) -> ProviderGraphV4Result<V4RelationSummary> {
    let mut emitter = RelationEmitter::new(
        spec.relation,
        spec.owner_base,
        spec.lists.len(),
        cas,
        options,
    )?;
    for (index, members) in spec.lists.iter().enumerate() {
        let owner_key = spec
            .owner_base
            .checked_add(index as u32)
            .ok_or(invalid("V4 relation owner key overflows"))?;
        let bitmap_plan = maybe_heavy_bitmap(spec.relation, owner_key, members, options)?;
        emitter.push_owner(members, bitmap_plan.is_some())?;
        if let Some(plan) = bitmap_plan {
            bitmaps.push(emitter.emit_heavy_bitmap_streamed(
                plan,
                members,
                options.member_page_bytes,
            )?);
        }
        emission.owner(progress)?;
    }
    emitter.finish()
}

fn emit_single_member_relation(
    cas: &mut CasBlockWriter,
    relation: &'static str,
    members: &[u32],
    options: &ProviderGraphV4Options,
    bitmaps: &mut Vec<V4HeavyBitmapSummary>,
    emission: &mut RelationEmissionProgress<'_>,
    progress: &mut ProgressReporter<'_>,
) -> ProviderGraphV4Result<V4RelationSummary> {
    let mut emitter = RelationEmitter::new(relation, 0, members.len(), cas, options)?;
    for (owner_key, member) in members.iter().enumerate() {
        let owner_members = std::slice::from_ref(member);
        let bitmap_plan = maybe_heavy_bitmap(relation, owner_key as u32, owner_members, options)?;
        emitter.push_owner(owner_members, bitmap_plan.is_some())?;
        if let Some(plan) = bitmap_plan {
            bitmaps.push(emitter.emit_heavy_bitmap_streamed(
                plan,
                owner_members,
                options.member_page_bytes,
            )?);
        }
        emission.owner(progress)?;
    }
    emitter.finish()
}

pub(super) fn emit_ordered_relation_lists(
    cas: &mut CasBlockWriter,
    relation: &'static str,
    owner_base: u32,
    lists: &[Vec<u32>],
    options: &ProviderGraphV4Options,
    emission: &mut RelationEmissionProgress<'_>,
    progress: &mut ProgressReporter<'_>,
) -> ProviderGraphV4Result<V4RelationSummary> {
    let mut emitter = RelationEmitter::new(relation, owner_base, lists.len(), cas, options)?;
    for members in lists {
        emitter.push_ordered_owner(members)?;
        emission.owner(progress)?;
    }
    emitter.finish()
}

pub(super) fn emit_direct_relations(
    cas: &mut CasBlockWriter,
    model: &GraphModel,
    options: &ProviderGraphV4Options,
    bitmaps: &mut Vec<V4HeavyBitmapSummary>,
    observe: &mut V4ObserveCounters,
    emission: &mut RelationEmissionProgress<'_>,
    progress: &mut ProgressReporter<'_>,
) -> ProviderGraphV4Result<Vec<V4RelationSummary>> {
    let mut summaries = Vec::with_capacity(2);
    let mut scratch = Vec::new();
    let mut group_emitter = RelationEmitter::new(
        "group_sets_direct",
        0,
        model.group_components.len(),
        cas,
        options,
    )?;
    for (group, components) in model.group_components.iter().enumerate() {
        let scratch_members = components.iter().try_fold(0usize, |total, component| {
            total
                .checked_add(model.component_sets[*component as usize].len())
                .ok_or(invalid(
                    "resource_admission: direct group/set scratch count overflows",
                ))
        })?;
        emission
            .admission
            .reserve_scratch_members("direct group/set union", scratch_members)?;
        sorted_union_into(
            components
                .iter()
                .map(|component| model.component_sets[*component as usize].as_slice()),
            &mut scratch,
        );
        observe.direct_group_set_emission_owner_visits = observe
            .direct_group_set_emission_owner_visits
            .checked_add(1)
            .ok_or(invalid("V4 group/set owner traversal count overflows"))?;
        observe.direct_group_set_emission_edge_visits = observe
            .direct_group_set_emission_edge_visits
            .checked_add(scratch.len() as u64)
            .ok_or(invalid("V4 group/set edge traversal count overflows"))?;
        let bitmap_plan = maybe_heavy_bitmap("group_sets_direct", group as u32, &scratch, options)?;
        group_emitter.push_owner(&scratch, bitmap_plan.is_some())?;
        if let Some(plan) = bitmap_plan {
            bitmaps.push(group_emitter.emit_heavy_bitmap_streamed(
                plan,
                &scratch,
                options.member_page_bytes,
            )?);
        }
        emission.owner(progress)?;
    }
    summaries.push(group_emitter.finish()?);
    let mut set_emitter = RelationEmitter::new(
        "set_groups_direct",
        model.set_base,
        model.set_components.len(),
        cas,
        options,
    )?;
    let mut maximum_groups_per_set = 0u64;
    for (set_index, components) in model.set_components.iter().enumerate() {
        let scratch_members = components.iter().try_fold(0usize, |total, component| {
            total
                .checked_add(model.component_groups[*component as usize].len())
                .ok_or(invalid(
                    "resource_admission: direct set/group scratch count overflows",
                ))
        })?;
        emission
            .admission
            .reserve_scratch_members("direct set/group union", scratch_members)?;
        sorted_union_into(
            components
                .iter()
                .map(|component| model.component_groups[*component as usize].as_slice()),
            &mut scratch,
        );
        observe.set_group_expansion_owner_visits = observe
            .set_group_expansion_owner_visits
            .checked_add(1)
            .ok_or(invalid("V4 set/group owner traversal count overflows"))?;
        observe.set_group_expansion_edge_visits = observe
            .set_group_expansion_edge_visits
            .checked_add(scratch.len() as u64)
            .ok_or(invalid("V4 set/group edge traversal count overflows"))?;
        maximum_groups_per_set = maximum_groups_per_set.max(scratch.len() as u64);
        let owner_key = model
            .set_base
            .checked_add(set_index as u32)
            .ok_or(invalid("V4 provider-set owner key overflows"))?;
        let bitmap_plan = maybe_heavy_bitmap("set_groups_direct", owner_key, &scratch, options)?;
        set_emitter.push_owner(&scratch, bitmap_plan.is_some())?;
        if let Some(plan) = bitmap_plan {
            bitmaps.push(set_emitter.emit_heavy_bitmap_streamed(
                plan,
                &scratch,
                options.member_page_bytes,
            )?);
        }
        emission.owner(progress)?;
    }
    summaries.push(set_emitter.finish()?);
    observe.maximum_groups_per_set = maximum_groups_per_set;
    observe.maximum_groups_per_set_computed = 1;
    Ok(summaries)
}

pub(super) fn emit_pattern_relations(
    cas: &mut CasBlockWriter,
    model: &GraphModel,
    options: &ProviderGraphV4Options,
    bitmaps: &mut Vec<V4HeavyBitmapSummary>,
    emission: &mut RelationEmissionProgress<'_>,
    progress: &mut ProgressReporter<'_>,
) -> ProviderGraphV4Result<Vec<V4RelationSummary>> {
    Ok(vec![
        emit_single_member_relation(
            cas,
            "group_patterns",
            &model.group_patterns,
            options,
            bitmaps,
            emission,
            progress,
        )?,
        emit_relation_lists(
            cas,
            RelationListSpec {
                relation: "pattern_groups",
                owner_base: 0,
                lists: &model.pattern_groups,
            },
            options,
            bitmaps,
            emission,
            progress,
        )?,
        emit_relation_lists(
            cas,
            RelationListSpec {
                relation: "pattern_sets",
                owner_base: 0,
                lists: &model.pattern_sets,
            },
            options,
            bitmaps,
            emission,
            progress,
        )?,
        emit_relation_lists(
            cas,
            RelationListSpec {
                relation: "set_patterns",
                owner_base: model.set_base,
                lists: &model.set_patterns,
            },
            options,
            bitmaps,
            emission,
            progress,
        )?,
        emit_relation_lists(
            cas,
            RelationListSpec {
                relation: "npi_patterns",
                owner_base: 0,
                lists: &model.npi_patterns,
            },
            options,
            bitmaps,
            emission,
            progress,
        )?,
    ])
}
