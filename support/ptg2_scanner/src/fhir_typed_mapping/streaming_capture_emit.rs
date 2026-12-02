// Licensed under the HealthPorta Non-Commercial License (see LICENSE).
//! PostgreSQL binary COPY batch emitters for `StreamingTypedHyperedgeCapture`.

use super::array_codec::{write_bool_field, write_i32_array_field, write_i64_array_field};
use super::hyperedge_producer::TypedHyperedgeProducer;
use super::streaming_capture::StreamingTypedHyperedgeCapture;
use super::write_field;

#[inline]
fn write_opt_text_field(out: &mut Vec<u8>, value: Option<&str>) {
    match value {
        Some(text) => write_field(out, text.as_bytes()),
        None => out.extend_from_slice(&(-1i32).to_be_bytes()),
    }
}

impl StreamingTypedHyperedgeCapture {
    pub fn next_table_batch_bytes(
        &mut self,
        table_kind: &str,
        max_rows: usize,
    ) -> Result<(Vec<u8>, usize), &'static str> {
        if !self.finalized {
            return Err("streaming capture must be finalized before emitting COPY bytes");
        }
        let limit = max_rows.max(1);
        match table_kind {
            "networks" => TypedHyperedgeProducer::emit_batch(
                &mut self.cursors.networks,
                self.canon_networks.len(),
                limit,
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
                TypedHyperedgeProducer::emit_batch(
                    &mut self.cursors.locations,
                    canon_locs.len(),
                    limit,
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
                TypedHyperedgeProducer::emit_batch(
                    &mut self.cursors.network_sets,
                    sets.len(),
                    limit,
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
                TypedHyperedgeProducer::emit_batch(
                    &mut self.cursors.location_sets,
                    sets.len(),
                    limit,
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
                TypedHyperedgeProducer::emit_batch(
                    &mut self.cursors.roles,
                    roles.len(),
                    limit,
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
                TypedHyperedgeProducer::emit_batch(
                    &mut self.cursors.provider_only_roles,
                    roles.len(),
                    limit,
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
                TypedHyperedgeProducer::emit_batch(
                    &mut self.cursors.period_bounds,
                    bounds.len(),
                    limit,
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
                TypedHyperedgeProducer::emit_batch(
                    &mut self.cursors.organizations,
                    orgs.len(),
                    limit,
                    |idx, out| {
                        let (rid, hash) = &orgs[idx];
                        out.extend_from_slice(&2i16.to_be_bytes());
                        write_field(out, rid);
                        write_field(out, hash);
                        Ok(())
                    },
                )
            }
            _ => Err("unknown streaming capture table kind"),
        }
    }
}
