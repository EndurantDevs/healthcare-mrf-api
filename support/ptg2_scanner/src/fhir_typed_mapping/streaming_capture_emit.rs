// Licensed under the HealthPorta Non-Commercial License (see LICENSE).
//! PostgreSQL binary COPY batch emitters for `StreamingTypedHyperedgeCapture`.

use super::array_codec::{write_bool_field, write_i32_array_field, write_i64_array_field};
use super::hyperedge_producer::TypedHyperedgeProducer;
use super::streaming_capture::StreamingTypedHyperedgeCapture;
use super::write_field;
use crate::network_membership_codec::COPY_HEADER;

const STREAMING_MAX_BATCH_BYTES: usize = 8 * 1024 * 1024;

fn emit_batch_parallel<F, S>(
    cursor: &mut usize,
    total_len: usize,
    limit: usize,
    max_bytes: usize,
    row_size: S,
    write_row: F,
) -> Result<(Vec<u8>, usize), &'static str>
where
    S: Fn(usize) -> usize,
    F: Fn(usize, &mut Vec<u8>) -> Result<(), &'static str>,
{
    if *cursor >= total_len {
        return Ok((Vec::new(), 0));
    }
    let budget = max_bytes.max(1);
    let start = *cursor;
    let mut cur_bytes = COPY_HEADER.len();
    let mut end = start;
    let max_end = total_len.min(start.saturating_add(limit));
    while end < max_end {
        if end > start && cur_bytes >= budget {
            break;
        }
        cur_bytes = cur_bytes.saturating_add(row_size(end));
        end += 1;
    }
    let emitted = end - start;
    *cursor = end;
    let mut out = Vec::with_capacity(cur_bytes.saturating_add(2));
    out.extend_from_slice(COPY_HEADER);
    for idx in start..end {
        write_row(idx, &mut out)?;
    }
    out.extend_from_slice(&(-1i16).to_be_bytes());
    Ok((out, emitted))
}

#[inline]
fn write_opt_text_field(out: &mut Vec<u8>, value: Option<&str>) {
    match value {
        Some(text) => write_field(out, text.as_bytes()),
        None => out.extend_from_slice(&(-1i32).to_be_bytes()),
    }
}

impl StreamingTypedHyperedgeCapture {
    fn release_emitted_table(&mut self, table_kind: &str) {
        match table_kind {
            "networks" => {
                let _ = std::mem::take(&mut self.canon_networks);
                self.cursors.networks = 0;
            }
            "locations" => {
                let _ = std::mem::take(&mut self.canon_locations);
                let _ = std::mem::take(&mut self.locations);
                self.cursors.locations = 0;
            }
            "network_sets" => {
                let _ = std::mem::take(&mut self.canon_net_sets);
                self.cursors.network_sets = 0;
            }
            "location_sets" => {
                let _ = std::mem::take(&mut self.canon_loc_sets);
                self.cursors.location_sets = 0;
            }
            "roles" => {
                let _ = std::mem::take(&mut self.accepted_roles);
                let _ = std::mem::take(&mut self.accepted_arena);
                self.cursors.roles = 0;
            }
            "provider_only_roles" => {
                let _ = std::mem::take(&mut self.provider_only_roles);
                let _ = std::mem::take(&mut self.provider_only_arena);
                self.cursors.provider_only_roles = 0;
            }
            "period_bounds" => {
                let _ = std::mem::take(&mut self.canon_period_bounds);
                self.cursors.period_bounds = 0;
            }
            "organizations" => {
                let _ = std::mem::take(&mut self.org_coverage);
                self.cursors.organizations = 0;
            }
            _ => {}
        }
    }

    pub fn next_table_batch_bytes(
        &mut self,
        table_kind: &str,
        max_rows: usize,
    ) -> Result<(Vec<u8>, usize), &'static str> {
        if !self.finalized {
            return Err("streaming capture must be finalized before emitting COPY bytes");
        }
        let limit = max_rows.max(1);
        let result = match table_kind {
            "networks" => TypedHyperedgeProducer::emit_batch_budgeted(
                &mut self.cursors.networks,
                self.canon_networks.len(),
                limit,
                STREAMING_MAX_BATCH_BYTES,
                |idx, out| {
                    out.extend_from_slice(&2i16.to_be_bytes());
                    write_field(out, &(idx as i32).to_be_bytes());
                    write_field(out, &self.canon_networks[idx]);
                    Ok(())
                },
            ),
            "locations" => {
                let locations_map = &self.locations;
                let canon_locs = &self.canon_locations;
                TypedHyperedgeProducer::emit_batch_budgeted(
                    &mut self.cursors.locations,
                    canon_locs.len(),
                    limit,
                    STREAMING_MAX_BATCH_BYTES,
                    |idx, out| {
                        let loc_key = &canon_locs[idx];
                        let entry = locations_map
                            .get(loc_key.as_slice())
                            .ok_or("location entry missing during COPY encoding")?;
                        out.extend_from_slice(&5i16.to_be_bytes());
                        write_field(out, &(idx as i32).to_be_bytes());
                        write_field(out, loc_key);
                        write_field(out, &entry.site_id);
                        write_field(out, &entry.address_key);
                        write_field(out, &entry.canonical_identity);
                        Ok(())
                    },
                )
            }
            "network_sets" => {
                let sets = &self.canon_net_sets;
                emit_batch_parallel(
                    &mut self.cursors.network_sets,
                    sets.len(),
                    limit,
                    STREAMING_MAX_BATCH_BYTES,
                    |idx| {
                        let set = &sets[idx];
                        2 + 8 + 4 + 20 + set.seqs.len() * 8 + 4 + 20 + set.mults.len() * 12
                    },
                    |idx, out| {
                        let set = &sets[idx];
                        out.extend_from_slice(&3i16.to_be_bytes());
                        write_field(out, &(idx as i32).to_be_bytes());
                        write_i32_array_field(out, &set.seqs)?;
                        write_i64_array_field(out, &set.mults)?;
                        Ok(())
                    },
                )
            }
            "location_sets" => {
                let sets = &self.canon_loc_sets;
                emit_batch_parallel(
                    &mut self.cursors.location_sets,
                    sets.len(),
                    limit,
                    STREAMING_MAX_BATCH_BYTES,
                    |idx| {
                        let set = &sets[idx];
                        2 + 8 + 4 + 20 + set.seqs.len() * 8 + 4 + 20 + set.mults.len() * 12
                    },
                    |idx, out| {
                        let set = &sets[idx];
                        out.extend_from_slice(&3i16.to_be_bytes());
                        write_field(out, &(idx as i32).to_be_bytes());
                        write_i32_array_field(out, &set.seqs)?;
                        write_i64_array_field(out, &set.mults)?;
                        Ok(())
                    },
                )
            }
            "roles" => {
                let roles = &self.accepted_roles;
                let arena = &self.accepted_arena;
                emit_batch_parallel(
                    &mut self.cursors.roles,
                    roles.len(),
                    limit,
                    STREAMING_MAX_BATCH_BYTES,
                    |idx| {
                        let role = &roles[idx];
                        2 + 4
                            + role.npi.len as usize
                            + 5
                            + 4
                            + role.resource_id.len as usize
                            + 8
                            + 8
                    },
                    |idx, out| {
                        let role = &roles[idx];
                        out.extend_from_slice(&5i16.to_be_bytes());
                        write_field(out, role.npi.slice(arena));
                        write_bool_field(out, role.is_affiliation);
                        write_field(out, role.resource_id.slice(arena));
                        write_field(out, &role.net_set_id.to_be_bytes());
                        write_field(out, &role.loc_set_id.to_be_bytes());
                        Ok(())
                    },
                )
            }
            "provider_only_roles" => {
                let roles = &self.provider_only_roles;
                let arena = &self.provider_only_arena;
                emit_batch_parallel(
                    &mut self.cursors.provider_only_roles,
                    roles.len(),
                    limit,
                    STREAMING_MAX_BATCH_BYTES,
                    |idx| {
                        let role = &roles[idx];
                        2 + 4
                            + role.network_key.len as usize
                            + 4
                            + role.provider_id.len as usize
                            + 5
                            + 4
                            + role.resource_id.len as usize
                    },
                    |idx, out| {
                        let role = &roles[idx];
                        out.extend_from_slice(&4i16.to_be_bytes());
                        write_field(out, role.network_key.slice(arena));
                        write_field(out, role.provider_id.slice(arena));
                        write_bool_field(out, role.is_affiliation);
                        write_field(out, role.resource_id.slice(arena));
                        Ok(())
                    },
                )
            }
            "period_bounds" => {
                let bounds = &self.canon_period_bounds;
                TypedHyperedgeProducer::emit_batch_budgeted(
                    &mut self.cursors.period_bounds,
                    bounds.len(),
                    limit,
                    STREAMING_MAX_BATCH_BYTES,
                    |idx, out| {
                        let (start, end) = &bounds[idx];
                        out.extend_from_slice(&3i16.to_be_bytes());
                        write_field(out, &(idx as i32).to_be_bytes());
                        write_opt_text_field(out, start.as_deref());
                        write_opt_text_field(out, end.as_deref());
                        Ok(())
                    },
                )
            }
            "organizations" => {
                let orgs = &self.org_coverage;
                TypedHyperedgeProducer::emit_batch_budgeted(
                    &mut self.cursors.organizations,
                    orgs.len(),
                    limit,
                    STREAMING_MAX_BATCH_BYTES,
                    |idx, out| {
                        let (rid, hash) = &orgs[idx];
                        out.extend_from_slice(&2i16.to_be_bytes());
                        write_field(out, rid);
                        write_field(out, hash);
                        Ok(())
                    },
                )
            }
            _ => return Err("unknown streaming capture table kind"),
        }?;
        if result.1 == 0 {
            self.release_emitted_table(table_kind);
        }
        Ok(result)
    }
}
