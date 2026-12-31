use super::*;

#[derive(Clone, Debug)]
pub(super) struct RelationShape {
    pub(super) relation: &'static str,
    pub(super) owner_count: usize,
    pub(super) member_count: u64,
}

pub(super) fn member_kind(relation: &str) -> String {
    format!("v4_{relation}_members_v1")
}

pub(super) fn locator_kind(relation: &str) -> String {
    format!("v4_{relation}_locators_v1")
}

pub(super) fn heavy_bitmap_kind(relation: &str) -> String {
    format!("v4_{relation}_heavy_bitmap_v1")
}

pub(super) fn aligned_page_bytes(page_bytes: usize, width: usize) -> usize {
    (page_bytes / width) * width
}

pub(super) fn pg_copy_row_bytes(
    object_kind: &str,
    payload_bytes: usize,
) -> ProviderGraphV4Result<u64> {
    let fields = [
        32usize,
        2,
        object_kind.len(),
        8,
        4,
        8,
        4, // codec = "none"
        8,
        8,
        payload_bytes,
    ];
    fields.iter().try_fold(2u64, |total, field| {
        total
            .checked_add(4)
            .and_then(|value| value.checked_add(*field as u64))
            .ok_or(invalid("V4 PostgreSQL COPY encoded size overflows"))
    })
}

pub(super) fn paged_encoded_bytes(
    object_kind: &str,
    total_bytes: u64,
    page_bytes: usize,
) -> ProviderGraphV4Result<u64> {
    if total_bytes == 0 {
        return Ok(0);
    }
    let full_pages = total_bytes / page_bytes as u64;
    let remainder = (total_bytes % page_bytes as u64) as usize;
    let full_row = pg_copy_row_bytes(object_kind, page_bytes)?;
    let mut total = full_pages
        .checked_mul(full_row)
        .ok_or(invalid("V4 paged encoded byte count overflows"))?;
    if remainder > 0 {
        total = total
            .checked_add(pg_copy_row_bytes(object_kind, remainder)?)
            .ok_or(invalid("V4 paged encoded byte count overflows"))?;
    }
    Ok(total)
}

pub(super) fn relation_encoded_bytes(
    shape: &RelationShape,
    options: &ProviderGraphV4Options,
) -> ProviderGraphV4Result<u64> {
    let member_page_bytes = aligned_page_bytes(options.member_page_bytes, 4);
    let locator_page_bytes = aligned_page_bytes(options.locator_page_bytes, LOCATOR_BYTES);
    let member_bytes = shape
        .member_count
        .checked_mul(4)
        .ok_or(invalid("V4 relation member byte count overflows"))?;
    let locator_bytes = (shape.owner_count as u64)
        .checked_mul(LOCATOR_BYTES as u64)
        .ok_or(invalid("V4 relation locator byte count overflows"))?;
    paged_encoded_bytes(
        &member_kind(shape.relation),
        member_bytes,
        member_page_bytes,
    )?
    .checked_add(paged_encoded_bytes(
        &locator_kind(shape.relation),
        locator_bytes,
        locator_page_bytes,
    )?)
    .ok_or(invalid("V4 relation encoded byte count overflows"))
}

pub(super) fn dictionary_copy_bytes(
    row_field_widths: &[usize],
    row_count: usize,
) -> ProviderGraphV4Result<u64> {
    let row_bytes = row_field_widths.iter().try_fold(2u64, |total, width| {
        total
            .checked_add(4)
            .and_then(|value| value.checked_add(*width as u64))
            .ok_or(invalid("V4 dictionary COPY row size overflows"))
    })?;
    (PG_COPY_HEADER.len() as u64)
        .checked_add(2)
        .and_then(|value| value.checked_add(row_bytes.checked_mul(row_count as u64)?))
        .ok_or(invalid("V4 dictionary COPY encoded size overflows"))
}

pub(super) fn tax_identity_copy_bytes(model: &V4TaxIdentityModel) -> ProviderGraphV4Result<u64> {
    let token_bytes = dictionary_copy_bytes(&[4, 16, 32], model.tin_hmacs.len())?;
    let group_rows =
        model
            .group_rows
            .iter()
            .try_fold(0u64, |total, (_, state, tin_key, bitmap)| {
                let row_bytes = 2u64
                    .checked_add(4 + GLOBAL_ID_BYTES as u64)
                    .and_then(|value| value.checked_add(4 + state.as_str().len() as u64))
                    .and_then(|value| value.checked_add(4 + u64::from(tin_key.is_some()) * 4))
                    .and_then(|value| value.checked_add(4 + bitmap.len() as u64))
                    .ok_or(invalid("V4 tax identity COPY row size overflows"))?;
                total
                    .checked_add(row_bytes)
                    .ok_or(invalid("V4 tax identity COPY size overflows"))
            })?;
    token_bytes
        .checked_add(PG_COPY_HEADER.len() as u64)
        .and_then(|value| value.checked_add(2))
        .and_then(|value| value.checked_add(group_rows))
        .ok_or(invalid("V4 tax identity COPY size overflows"))
}

#[derive(Clone, Copy, Debug)]
pub(super) struct HeavyBitmapPlan {
    pub(super) relation: &'static str,
    pub(super) owner_key: u32,
    pub(super) member_count: u64,
    pub(super) member_base: u32,
    pub(super) member_span: u64,
    pub(super) logical_byte_count: u64,
    pub(super) raw_byte_count: u64,
    pub(super) vector_byte_count: u64,
    pub(super) encoded_byte_count: u64,
    pub(super) block_count: u64,
}

fn maybe_heavy_bitmap_geometry(
    relation: &'static str,
    owner_key: u32,
    member_count: usize,
    member_bounds: Option<(u32, u32)>,
    options: &ProviderGraphV4Options,
) -> ProviderGraphV4Result<Option<HeavyBitmapPlan>> {
    if member_count < options.heavy_owner_member_threshold || member_count == 0 {
        return Ok(None);
    }
    let Some(fragment_content_bytes) = options
        .member_page_bytes
        .checked_sub(HEAVY_BITMAP_FRAGMENT_HEADER_BYTES)
        .filter(|value| *value > 0)
    else {
        return Ok(None);
    };
    let (minimum, maximum) = member_bounds.ok_or(invalid(
        "V4 heavy bitmap geometry lacks non-empty member bounds",
    ))?;
    let span = u64::from(maximum)
        .checked_sub(u64::from(minimum))
        .and_then(|value| value.checked_add(1))
        .ok_or(invalid("V4 heavy bitmap span overflows"))?;
    let bitmap_bytes = span
        .checked_add(7)
        .and_then(|value| value.checked_div(8))
        .ok_or(invalid("V4 heavy bitmap byte count overflows"))?;
    let logical_byte_count = (HEAVY_BITMAP_HEADER_BYTES as u64)
        .checked_add(bitmap_bytes)
        .ok_or(invalid("V4 heavy bitmap payload size overflows"))?;
    let fragment_count = logical_byte_count
        .checked_add(fragment_content_bytes as u64 - 1)
        .and_then(|value| value.checked_div(fragment_content_bytes as u64))
        .ok_or(invalid("V4 heavy bitmap fragment count overflows"))?;
    let payload_bytes = logical_byte_count
        .checked_add(
            fragment_count
                .checked_mul(HEAVY_BITMAP_FRAGMENT_HEADER_BYTES as u64)
                .ok_or(invalid("V4 heavy bitmap framing size overflows"))?,
        )
        .ok_or(invalid("V4 heavy bitmap payload size overflows"))?;
    let vector_bytes = (member_count as u64)
        .checked_mul(4)
        .ok_or(invalid("V4 heavy vector size overflows"))?;
    let bitmap_encoded_bytes = paged_encoded_bytes(
        &heavy_bitmap_kind(relation),
        payload_bytes,
        options.member_page_bytes,
    )?;
    if bitmap_encoded_bytes
        .checked_add(options.heavy_bitmap_minimum_savings_bytes as u64)
        .is_none_or(|required| required > vector_bytes)
    {
        return Ok(None);
    }
    invalid_conversion(u32::try_from(span), "V4 heavy bitmap span exceeds uint32")?;
    invalid_conversion(
        u32::try_from(member_count),
        "V4 heavy bitmap member count exceeds uint32",
    )?;
    Ok(Some(HeavyBitmapPlan {
        relation,
        owner_key,
        member_count: member_count as u64,
        member_base: minimum,
        member_span: span,
        logical_byte_count,
        raw_byte_count: payload_bytes,
        vector_byte_count: vector_bytes,
        encoded_byte_count: bitmap_encoded_bytes,
        block_count: fragment_count,
    }))
}

pub(super) fn maybe_heavy_bitmap(
    relation: &'static str,
    owner_key: u32,
    members: &[u32],
    options: &ProviderGraphV4Options,
) -> ProviderGraphV4Result<Option<HeavyBitmapPlan>> {
    maybe_heavy_bitmap_geometry(
        relation,
        owner_key,
        members.len(),
        members.first().copied().zip(members.last().copied()),
        options,
    )
}

#[derive(Debug)]
pub(super) struct LayoutSizes {
    pub(super) common: u64,
    pub(super) direct_graph: u64,
    pub(super) pattern_graph: u64,
    pub(super) direct_inferred_taxonomy: u64,
    pub(super) pattern_inferred_taxonomy: u64,
    pub(super) direct_mapping: u64,
    pub(super) pattern_mapping: u64,
    pub(super) direct_map_payload: u64,
    pub(super) pattern_map_payload: u64,
    pub(super) direct_map_coordinate_count: u64,
    pub(super) pattern_map_coordinate_count: u64,
    pub(super) direct_map_pack_count: u64,
    pub(super) pattern_map_pack_count: u64,
    pub(super) direct_map_object_kind_count: u64,
    pub(super) pattern_map_object_kind_count: u64,
    pub(super) direct: u64,
    pub(super) pattern: u64,
}

pub(super) fn complete_prefix_projection_eligible(
    projection_encoded_bytes: u64,
    options: &ProviderGraphV4Options,
) -> bool {
    projection_encoded_bytes <= options.max_npi_prefix_override_bytes
        && options
            .max_estimated_model_bytes
            .is_none_or(|limit| projection_encoded_bytes <= limit)
}

#[derive(Debug)]
pub(super) struct PlannedRelationPersistence {
    pub(super) relation: &'static str,
    pub(super) graph_encoded_bytes: u64,
    pub(super) coordinate_count_by_kind: BTreeMap<String, u64>,
    pub(super) logical_member_count: u64,
    pub(super) vector_member_count: u64,
    pub(super) heavy_owner_plans: Vec<HeavyBitmapPlan>,
}

#[derive(Debug, Eq, PartialEq)]
pub(super) struct MappingPersistenceSizes {
    pub(super) total_encoded_bytes: u64,
    pub(super) map_payload_encoded_bytes: u64,
    pub(super) coordinate_count: u64,
    pub(super) pack_count: u64,
    pub(super) object_kind_count: u64,
}

pub(super) fn copy_row_encoded_bytes(field_widths: &[usize]) -> ProviderGraphV4Result<u64> {
    field_widths.iter().try_fold(2u64, |total, width| {
        total
            .checked_add(4)
            .and_then(|value| value.checked_add(*width as u64))
            .ok_or(invalid("V4 metadata row encoded size overflows"))
    })
}

fn paged_block_count(total_bytes: u64, page_bytes: usize) -> ProviderGraphV4Result<u64> {
    if total_bytes == 0 {
        return Ok(0);
    }
    total_bytes
        .checked_add(page_bytes as u64 - 1)
        .and_then(|value| value.checked_div(page_bytes as u64))
        .ok_or(invalid("V4 planned block count overflows"))
}

pub(super) fn planned_relation_persistence(
    relation: &'static str,
    owner_base: u32,
    owner_count: usize,
    owner_geometries: impl IntoIterator<Item = ProviderGraphV4Result<(usize, Option<(u32, u32)>)>>,
    options: &ProviderGraphV4Options,
) -> ProviderGraphV4Result<PlannedRelationPersistence> {
    let mut vector_member_count = 0u64;
    let mut bitmap_encoded_bytes = 0u64;
    let mut logical_member_count = 0u64;
    let mut heavy_owner_plans = Vec::new();
    let mut observed_owner_count = 0usize;
    for (owner_index, geometry) in owner_geometries.into_iter().enumerate() {
        let (member_count, member_bounds) = geometry?;
        let owner_key = owner_base
            .checked_add(owner_index as u32)
            .ok_or(invalid("V4 planned relation owner key overflows"))?;
        logical_member_count = logical_member_count
            .checked_add(member_count as u64)
            .ok_or(invalid("V4 planned logical member count overflows"))?;
        if let Some(plan) =
            maybe_heavy_bitmap_geometry(relation, owner_key, member_count, member_bounds, options)?
        {
            bitmap_encoded_bytes = bitmap_encoded_bytes
                .checked_add(plan.encoded_byte_count)
                .ok_or(invalid("V4 planned bitmap byte count overflows"))?;
            heavy_owner_plans.push(plan);
        } else {
            vector_member_count = vector_member_count
                .checked_add(member_count as u64)
                .ok_or(invalid("V4 planned vector member count overflows"))?;
        }
        observed_owner_count = observed_owner_count
            .checked_add(1)
            .ok_or(invalid("V4 planned relation owner count overflows"))?;
    }
    if observed_owner_count != owner_count {
        return Err(invalid("V4 planned relation owner count changed"));
    }
    let graph_encoded_bytes = relation_encoded_bytes(
        &RelationShape {
            relation,
            owner_count,
            member_count: vector_member_count,
        },
        options,
    )?
    .checked_add(bitmap_encoded_bytes)
    .ok_or(invalid("V4 planned relation byte count overflows"))?;
    let mut coordinate_count_by_kind = BTreeMap::new();
    let member_bytes = vector_member_count
        .checked_mul(4)
        .ok_or(invalid("V4 planned member byte count overflows"))?;
    let member_blocks = paged_block_count(
        member_bytes,
        aligned_page_bytes(options.member_page_bytes, 4),
    )?;
    let locator_blocks = paged_block_count(
        (owner_count as u64)
            .checked_mul(LOCATOR_BYTES as u64)
            .ok_or(invalid("V4 planned locator byte count overflows"))?,
        aligned_page_bytes(options.locator_page_bytes, LOCATOR_BYTES),
    )?;
    if member_blocks > 0 {
        coordinate_count_by_kind.insert(member_kind(relation), member_blocks);
    }
    if locator_blocks > 0 {
        coordinate_count_by_kind.insert(locator_kind(relation), locator_blocks);
    }
    let heavy_blocks = heavy_owner_plans.iter().try_fold(0u64, |total, plan| {
        total
            .checked_add(plan.block_count)
            .ok_or(invalid("V4 planned heavy bitmap block count overflows"))
    })?;
    if heavy_blocks > 0 {
        coordinate_count_by_kind.insert(heavy_bitmap_kind(relation), heavy_blocks);
    }
    Ok(PlannedRelationPersistence {
        relation,
        graph_encoded_bytes,
        coordinate_count_by_kind,
        logical_member_count,
        vector_member_count,
        heavy_owner_plans,
    })
}

pub(super) fn planned_list_relation_persistence(
    relation: &'static str,
    owner_base: u32,
    lists: &[Vec<u32>],
    options: &ProviderGraphV4Options,
) -> ProviderGraphV4Result<PlannedRelationPersistence> {
    planned_relation_persistence(
        relation,
        owner_base,
        lists.len(),
        lists.iter().map(|members| {
            Ok((
                members.len(),
                members.first().copied().zip(members.last().copied()),
            ))
        }),
        options,
    )
}

pub(super) fn planned_ordered_relation_persistence(
    relation: &'static str,
    owner_base: u32,
    owner_count: usize,
    member_count: u64,
    options: &ProviderGraphV4Options,
) -> ProviderGraphV4Result<PlannedRelationPersistence> {
    let graph_encoded_bytes = relation_encoded_bytes(
        &RelationShape {
            relation,
            owner_count,
            member_count,
        },
        options,
    )?;
    let mut coordinate_count_by_kind = BTreeMap::new();
    let member_blocks = paged_block_count(
        member_count
            .checked_mul(4)
            .ok_or(invalid("V4 ordered relation member bytes overflow"))?,
        aligned_page_bytes(options.member_page_bytes, 4),
    )?;
    let locator_blocks = paged_block_count(
        (owner_count as u64)
            .checked_mul(LOCATOR_BYTES as u64)
            .ok_or(invalid("V4 ordered relation locator bytes overflow"))?,
        aligned_page_bytes(options.locator_page_bytes, LOCATOR_BYTES),
    )?;
    if member_blocks > 0 {
        coordinate_count_by_kind.insert(member_kind(relation), member_blocks);
    }
    if locator_blocks > 0 {
        coordinate_count_by_kind.insert(locator_kind(relation), locator_blocks);
    }
    let _ = owner_base;
    Ok(PlannedRelationPersistence {
        relation,
        graph_encoded_bytes,
        coordinate_count_by_kind,
        logical_member_count: member_count,
        vector_member_count: member_count,
        heavy_owner_plans: Vec::new(),
    })
}

pub(super) fn planned_direct_set_group_persistence(
    model: &GraphModel,
    options: &ProviderGraphV4Options,
) -> ProviderGraphV4Result<PlannedRelationPersistence> {
    planned_relation_persistence(
        "set_groups_direct",
        model.set_base,
        model.set_patterns.len(),
        model.set_patterns.iter().map(|patterns| {
            let mut member_count = 0usize;
            let mut minimum = None;
            let mut maximum = None;
            for pattern in patterns {
                let groups = &model.pattern_groups[*pattern as usize];
                member_count = member_count
                    .checked_add(groups.len())
                    .ok_or(invalid("V4 planned set/group count overflows"))?;
                minimum = minimum.into_iter().chain(groups.first().copied()).min();
                maximum = maximum.into_iter().chain(groups.last().copied()).max();
            }
            Ok((member_count, minimum.zip(maximum)))
        }),
        options,
    )
}

fn relation_manifest_row_encoded_bytes(
    plan: &PlannedRelationPersistence,
) -> ProviderGraphV4Result<u64> {
    copy_row_encoded_bytes(&[
        8,
        plan.relation.len(),
        member_kind(plan.relation).len(),
        locator_kind(plan.relation).len(),
        8,
        8,
        8,
        8,
        2,
        4,
        4,
        4,
        8,
    ])
}

fn heavy_owner_rows_encoded_bytes(plan: &PlannedRelationPersistence) -> ProviderGraphV4Result<u64> {
    plan.heavy_owner_plans
        .iter()
        .try_fold(0u64, |total, owner| {
            total
                .checked_add(copy_row_encoded_bytes(&[
                    8,
                    owner.relation.len(),
                    8,
                    heavy_bitmap_kind(owner.relation).len(),
                    8,
                    8,
                    8,
                    4,
                    8,
                ])?)
                .ok_or(invalid("V4 heavy-owner metadata byte count overflows"))
        })
}

pub(super) fn map_root_row_encoded_bytes(representation: &str) -> ProviderGraphV4Result<u64> {
    copy_row_encoded_bytes(&[
        8,
        "complete".len(),
        2,
        "packed_coordinate_hash_v1".len(),
        representation.len(),
        "snapshot_local_v1".len(),
        32,
        4,
        8,
        8,
        8,
        8,
        8,
        8,
        8,
        8,
        4,
        8,
        8,
        8,
    ])
}

pub(super) fn layout_mapping_persistence_bytes(
    relations: &[PlannedRelationPersistence],
    representation: &str,
) -> ProviderGraphV4Result<MappingPersistenceSizes> {
    let mut coordinate_count_by_kind = BTreeMap::<String, u64>::new();
    for relation in relations {
        for (object_kind, coordinate_count) in &relation.coordinate_count_by_kind {
            let total = coordinate_count_by_kind
                .entry(object_kind.clone())
                .or_default();
            *total = total
                .checked_add(*coordinate_count)
                .ok_or(invalid("V4 map coordinate count overflows"))?;
        }
    }
    let relation_metadata_bytes = relations.iter().try_fold(0u64, |total, plan| {
        total
            .checked_add(relation_manifest_row_encoded_bytes(plan)?)
            .ok_or(invalid("V4 relation metadata bytes overflow"))
    })?;
    let heavy_metadata_bytes = relations.iter().try_fold(0u64, |total, plan| {
        total
            .checked_add(heavy_owner_rows_encoded_bytes(plan)?)
            .ok_or(invalid("V4 heavy metadata bytes overflow"))
    })?;
    mapping_persistence_bytes(
        coordinate_count_by_kind,
        relation_metadata_bytes,
        heavy_metadata_bytes,
        representation,
    )
}
