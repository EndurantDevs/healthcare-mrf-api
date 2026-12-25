// Licensed under the HealthPorta Non-Commercial License (see LICENSE).
//! Compact interning dictionaries for single-pass network statistics aggregation.

use crate::fhir_typed_mapping::{FastHashMap, EMPTY_SLOT};
use xxhash_rust::xxh3::xxh3_64;

pub(crate) const EMPTY_SPEC_SET: u32 = 0;
pub(crate) const NO_NPI: u32 = u32::MAX;
pub(crate) const NO_ADDR: u32 = u32::MAX;
pub(crate) const NO_FIVE_DIGIT: u32 = u32::MAX;
pub(crate) const NO_STATE: u16 = u16::MAX;
pub(crate) const FIVE_DIGIT_SPACE: usize = 100_000;

#[derive(Clone, Copy)]
pub(crate) struct OfficeAttrs {
    pub(crate) npi_idx: u32,
    pub(crate) addr_idx: u32,
    pub(crate) any_spec_set: u32,
    pub(crate) zip5: u32,
    pub(crate) county_fips: u32,
    pub(crate) state_idx: u16,
}

#[derive(Default)]
pub(crate) struct SpecIdMap {
    by_spec_id: FastHashMap<i32, u16>,
    spec_ids: Vec<i32>,
}

impl SpecIdMap {
    pub(crate) fn intern(&mut self, spec_id: i32) -> Result<u16, &'static str> {
        if spec_id <= 0 {
            return Err("invalid non-positive specialty_id in network stats stream");
        }
        if let Some(&dense) = self.by_spec_id.get(&spec_id) {
            return Ok(dense);
        }
        let next = self.spec_ids.len();
        if next >= u16::MAX as usize {
            return Err("specialty dimension capacity exceeded");
        }
        let dense = next as u16;
        self.spec_ids.push(spec_id);
        self.by_spec_id.insert(spec_id, dense);
        Ok(dense)
    }

    pub(crate) fn len(&self) -> usize {
        self.spec_ids.len()
    }

    #[inline]
    pub(crate) fn spec_id(&self, dense: u16) -> i32 {
        self.spec_ids[dense as usize]
    }
}

pub(crate) struct SpecSetInterner {
    arena: Vec<u16>,
    offsets: Vec<usize>,
    hash_heads: Vec<u32>,
    next_in_chain: Vec<u32>,
    lookup_dropped: bool,
}

impl Default for SpecSetInterner {
    fn default() -> Self {
        Self::new()
    }
}

impl SpecSetInterner {
    pub(crate) fn new() -> Self {
        // Index 0 is always the empty specialty slice.
        Self {
            arena: Vec::new(),
            offsets: vec![0, 0],
            hash_heads: vec![EMPTY_SLOT; 1024],
            next_in_chain: vec![EMPTY_SLOT],
            lookup_dropped: false,
        }
    }

    #[inline]
    pub(crate) fn slice(&self, set_id: u32) -> &[u16] {
        let idx = set_id as usize;
        &self.arena[self.offsets[idx]..self.offsets[idx + 1]]
    }

    #[inline]
    fn hash_slice(specs: &[u16]) -> u64 {
        let mut bytes_buf = [0u8; 64];
        if specs.len() <= 32 {
            for (pos, &spec) in specs.iter().enumerate() {
                let le = spec.to_le_bytes();
                bytes_buf[pos * 2] = le[0];
                bytes_buf[pos * 2 + 1] = le[1];
            }
            xxh3_64(&bytes_buf[..specs.len() * 2])
        } else {
            let mut owned = Vec::with_capacity(specs.len() * 2);
            for &spec in specs {
                owned.extend_from_slice(&spec.to_le_bytes());
            }
            xxh3_64(&owned)
        }
    }

    fn rehash(&mut self) {
        let new_cap = (self.hash_heads.len() * 2).max(1024);
        let mask = new_cap - 1;
        let mut heads = vec![EMPTY_SLOT; new_cap];
        let count = self.offsets.len() - 1;
        for set_idx in 1..count {
            let slice = &self.arena[self.offsets[set_idx]..self.offsets[set_idx + 1]];
            let bucket = (Self::hash_slice(slice) as usize) & mask;
            self.next_in_chain[set_idx] = heads[bucket];
            heads[bucket] = set_idx as u32;
        }
        self.hash_heads = heads;
    }

    pub(crate) fn intern_sorted_unique(&mut self, specs: &[u16]) -> Result<u32, &'static str> {
        if self.lookup_dropped {
            return Err("specialty set lookup index already dropped");
        }
        if specs.is_empty() {
            return Ok(EMPTY_SPEC_SET);
        }
        let hash = Self::hash_slice(specs);
        let mask = self.hash_heads.len() - 1;
        let mut cursor = self.hash_heads[(hash as usize) & mask];
        while cursor != EMPTY_SLOT {
            let idx = cursor as usize;
            if &self.arena[self.offsets[idx]..self.offsets[idx + 1]] == specs {
                return Ok(cursor);
            }
            cursor = self.next_in_chain[idx];
        }
        let next_idx = self.offsets.len() - 1;
        // Bit 31 is reserved as a provider-only tag during aggregation.
        if next_idx >= (1usize << 31) - 1 {
            return Err("specialty set interner capacity exceeded");
        }
        if (next_idx + 1) * 10 > self.hash_heads.len() * 7 {
            self.rehash();
        }
        let mask = self.hash_heads.len() - 1;
        let bucket = (hash as usize) & mask;
        self.arena.extend_from_slice(specs);
        self.offsets.push(self.arena.len());
        self.next_in_chain.push(self.hash_heads[bucket]);
        let set_id = next_idx as u32;
        self.hash_heads[bucket] = set_id;
        Ok(set_id)
    }

    pub(crate) fn drop_lookup_index(&mut self) {
        self.hash_heads = Vec::new();
        self.next_in_chain = Vec::new();
        self.lookup_dropped = true;
    }
}

#[derive(Default)]
pub(crate) struct TaxMap {
    by_int_code: FastHashMap<i32, Vec<u16>>,
    by_code_key: FastHashMap<Box<[u8]>, u32>,
    code_specs: Vec<Vec<u16>>,
}

impl TaxMap {
    pub(crate) fn insert_codes(&mut self, int_code: i32, dense_specs: &[u16]) {
        let entry = self.by_int_code.entry(int_code).or_default();
        entry.extend_from_slice(dense_specs);
        entry.sort_unstable();
        entry.dedup();
    }

    pub(crate) fn insert_code_key(
        &mut self,
        code_key: &[u8],
        dense_specs: &[u16],
    ) -> Result<u32, &'static str> {
        if self.by_code_key.contains_key(code_key) {
            return Err("duplicate code_key in tax_map COPY stream");
        }
        let next = self.code_specs.len();
        if next >= (1usize << 31) - 1 {
            return Err("taxonomy code_key capacity exceeded");
        }
        let mut sorted = dense_specs.to_vec();
        sorted.sort_unstable();
        sorted.dedup();
        let idx = next as u32;
        self.code_specs.push(sorted);
        self.by_code_key.insert(code_key.into(), idx);
        Ok(idx)
    }

    #[inline]
    pub(crate) fn get(&self, int_code: i32) -> Option<&[u16]> {
        self.by_int_code.get(&int_code).map(Vec::as_slice)
    }

    #[inline]
    pub(crate) fn lookup_code_idx(&self, code_key: &[u8]) -> Option<u32> {
        self.by_code_key.get(code_key).copied()
    }

    #[inline]
    pub(crate) fn code_specs(&self, idx: u32) -> &[u16] {
        &self.code_specs[idx as usize]
    }

    pub(crate) fn clear_int_codes(&mut self) {
        self.by_int_code = FastHashMap::default();
    }

    pub(crate) fn clear_code_keys(&mut self) {
        self.by_code_key = FastHashMap::default();
        self.code_specs = Vec::new();
    }

    pub(crate) fn clear(&mut self) {
        self.clear_int_codes();
        self.clear_code_keys();
    }
}

#[derive(Default)]
pub(crate) struct NpiDict {
    by_npi: FastHashMap<i64, u32>,
    raw_npis: Vec<i64>,
    entity_types: Vec<u8>,
    npi_spec_sets: Vec<u32>,
    primary_spec_sets: Vec<u32>,
    lookup_dropped: bool,
}

impl NpiDict {
    pub(crate) fn reserve(&mut self, additional: usize) {
        if !self.lookup_dropped {
            self.by_npi.reserve(additional);
            self.raw_npis.reserve(additional);
        }
        self.entity_types.reserve(additional);
        self.npi_spec_sets.reserve(additional);
        self.primary_spec_sets.reserve(additional);
    }

    pub(crate) fn upsert_npi(
        &mut self,
        npi: i64,
        entity_type: u8,
        npi_spec_set: u32,
        primary_spec_set: u32,
    ) -> Result<u32, &'static str> {
        if self.lookup_dropped {
            return Err("NPI lookup index already dropped");
        }
        if let Some(&idx) = self.by_npi.get(&npi) {
            let slot = idx as usize;
            self.entity_types[slot] = self.entity_types[slot].max(entity_type);
            if npi_spec_set != EMPTY_SPEC_SET {
                self.npi_spec_sets[slot] = npi_spec_set;
            }
            if primary_spec_set != EMPTY_SPEC_SET {
                self.primary_spec_sets[slot] = primary_spec_set;
            }
            return Ok(idx);
        }
        let next = self.entity_types.len();
        if next >= (NO_NPI - 1) as usize {
            return Err("NPI dictionary capacity exceeded");
        }
        let idx = next as u32;
        self.raw_npis.push(npi);
        self.entity_types.push(entity_type);
        self.npi_spec_sets.push(npi_spec_set);
        self.primary_spec_sets.push(primary_spec_set);
        self.by_npi.insert(npi, idx);
        Ok(idx)
    }

    pub(crate) fn update_known_entity(
        &mut self,
        npi: i64,
        entity_type: u8,
    ) -> Result<bool, &'static str> {
        if self.lookup_dropped {
            return Err("NPI lookup index already dropped");
        }
        let Some(&idx) = self.by_npi.get(&npi) else {
            return Ok(false);
        };
        let slot = idx as usize;
        self.entity_types[slot] = self.entity_types[slot].max(entity_type);
        Ok(true)
    }

    #[inline]
    pub(crate) fn lookup(&self, npi: i64) -> Result<Option<u32>, &'static str> {
        if self.lookup_dropped {
            return Err("NPI lookup index already dropped");
        }
        Ok(self.by_npi.get(&npi).copied())
    }

    #[inline]
    pub(crate) fn len(&self) -> usize {
        self.entity_types.len()
    }

    #[inline]
    pub(crate) fn set_spec_sets(&mut self, idx: u32, npi_spec_set: u32, primary_spec_set: u32) {
        let slot = idx as usize;
        self.npi_spec_sets[slot] = npi_spec_set;
        self.primary_spec_sets[slot] = primary_spec_set;
    }

    pub(crate) fn get_or_insert_unknown(&mut self, npi: i64) -> Result<u32, &'static str> {
        if self.lookup_dropped {
            return Err("NPI lookup index already dropped");
        }
        if let Some(&idx) = self.by_npi.get(&npi) {
            return Ok(idx);
        }
        self.upsert_npi(npi, 0, EMPTY_SPEC_SET, EMPTY_SPEC_SET)
    }

    #[inline]
    pub(crate) fn entity_type(&self, idx: u32) -> u8 {
        self.entity_types[idx as usize]
    }

    #[inline]
    pub(crate) fn npi_spec_set(&self, idx: u32) -> u32 {
        self.npi_spec_sets[idx as usize]
    }

    #[inline]
    pub(crate) fn primary_spec_set(&self, idx: u32) -> u32 {
        self.primary_spec_sets[idx as usize]
    }

    #[inline]
    pub(crate) fn raw_npis(&self) -> &[i64] {
        &self.raw_npis
    }

    #[inline]
    pub(crate) fn raw_npi(&self, idx: u32) -> i64 {
        self.raw_npis[idx as usize]
    }

    #[inline]
    pub(crate) fn is_lookup_dropped(&self) -> bool {
        self.lookup_dropped
    }

    pub(crate) fn drop_lookup_index(&mut self) {
        self.by_npi = FastHashMap::default();
        self.raw_npis = Vec::new();
        self.lookup_dropped = true;
    }
}

#[derive(Default)]
pub(crate) struct StateDict {
    by_code: FastHashMap<Box<[u8]>, u16>,
    codes: Vec<Box<[u8]>>,
}

impl StateDict {
    pub(crate) fn intern(&mut self, code: &[u8]) -> Result<u16, &'static str> {
        if code.is_empty() || code.len() > 8 {
            return Err("invalid state_code length in office stream");
        }
        if let Some(&idx) = self.by_code.get(code) {
            return Ok(idx);
        }
        let next = self.codes.len();
        if next >= NO_STATE as usize {
            return Err("state_code dictionary capacity exceeded");
        }
        let idx = next as u16;
        let boxed: Box<[u8]> = code.into();
        self.codes.push(boxed.clone());
        self.by_code.insert(boxed, idx);
        Ok(idx)
    }

    #[inline]
    pub(crate) fn len(&self) -> usize {
        self.codes.len()
    }

    #[inline]
    pub(crate) fn code(&self, idx: u16) -> &[u8] {
        &self.codes[idx as usize]
    }
}

#[derive(Default)]
pub(crate) struct AddrInterner {
    by_uuid: FastHashMap<[u8; 16], u32>,
    next_id: u32,
}

impl AddrInterner {
    pub(crate) fn reserve(&mut self, additional: usize) {
        self.by_uuid.reserve(additional);
    }

    pub(crate) fn intern(&mut self, uuid: [u8; 16]) -> Result<u32, &'static str> {
        if let Some(&idx) = self.by_uuid.get(&uuid) {
            return Ok(idx);
        }
        if self.next_id >= NO_ADDR - 1 {
            return Err("address dictionary capacity exceeded");
        }
        let idx = self.next_id;
        self.next_id += 1;
        self.by_uuid.insert(uuid, idx);
        Ok(idx)
    }

    pub(crate) fn clear(&mut self) {
        self.by_uuid = FastHashMap::default();
    }
}

pub(crate) struct OfficeDict {
    key_arena: Vec<u8>,
    key_offsets: Vec<usize>,
    hash_heads: Vec<u32>,
    next_in_chain: Vec<u32>,
    offices: Vec<OfficeAttrs>,
    key_index_dropped: bool,
}

impl Default for OfficeDict {
    fn default() -> Self {
        Self::new()
    }
}

impl OfficeDict {
    pub(crate) fn new() -> Self {
        Self {
            key_arena: Vec::new(),
            key_offsets: vec![0],
            hash_heads: vec![EMPTY_SLOT; 4096],
            next_in_chain: Vec::new(),
            offices: Vec::new(),
            key_index_dropped: false,
        }
    }

    #[inline]
    fn key_slice(&self, idx: usize) -> &[u8] {
        &self.key_arena[self.key_offsets[idx]..self.key_offsets[idx + 1]]
    }

    fn rehash(&mut self) {
        let new_cap = (self.hash_heads.len() * 2).max(4096);
        let mask = new_cap - 1;
        let mut heads = vec![EMPTY_SLOT; new_cap];
        for idx in 0..self.offices.len() {
            let bucket = (xxh3_64(self.key_slice(idx)) as usize) & mask;
            self.next_in_chain[idx] = heads[bucket];
            heads[bucket] = idx as u32;
        }
        self.hash_heads = heads;
    }

    pub(crate) fn insert(
        &mut self,
        location_key: &[u8],
        attrs: OfficeAttrs,
    ) -> Result<u32, &'static str> {
        if self.key_index_dropped {
            return Err("office key index already dropped");
        }
        let hash = xxh3_64(location_key);
        let mask = self.hash_heads.len() - 1;
        let mut cursor = self.hash_heads[(hash as usize) & mask];
        while cursor != EMPTY_SLOT {
            let idx = cursor as usize;
            if self.key_slice(idx) == location_key {
                return Err("duplicate location_key in office stream");
            }
            cursor = self.next_in_chain[idx];
        }
        let next_idx = self.offices.len();
        if next_idx >= EMPTY_SLOT as usize {
            return Err("office dictionary capacity exceeded");
        }
        if (next_idx + 1) * 10 > self.hash_heads.len() * 7 {
            self.rehash();
        }
        let mask = self.hash_heads.len() - 1;
        let bucket = (hash as usize) & mask;
        self.key_arena.extend_from_slice(location_key);
        self.key_offsets.push(self.key_arena.len());
        self.next_in_chain.push(self.hash_heads[bucket]);
        self.offices.push(attrs);
        let idx = next_idx as u32;
        self.hash_heads[bucket] = idx;
        Ok(idx)
    }

    #[inline]
    pub(crate) fn lookup(&self, location_key: &[u8]) -> Option<u32> {
        if self.offices.is_empty() || self.hash_heads.is_empty() {
            return None;
        }
        let hash = xxh3_64(location_key);
        let mask = self.hash_heads.len() - 1;
        let mut cursor = self.hash_heads[(hash as usize) & mask];
        while cursor != EMPTY_SLOT {
            let idx = cursor as usize;
            if self.key_slice(idx) == location_key {
                return Some(cursor);
            }
            cursor = self.next_in_chain[idx];
        }
        None
    }

    pub(crate) fn reserve_attrs(&mut self, additional: usize) {
        self.offices.reserve(additional);
    }

    pub(crate) fn reserve_keyed(&mut self, estimated_offices: usize) {
        self.offices.reserve(estimated_offices);
        if self.key_index_dropped || !self.offices.is_empty() || estimated_offices == 0 {
            return;
        }
        let target_buckets = estimated_offices
            .saturating_mul(10)
            .div_ceil(7)
            .next_power_of_two()
            .clamp(4096, 1usize << 26);
        if target_buckets > self.hash_heads.len() {
            self.hash_heads.resize(target_buckets, EMPTY_SLOT);
        }
        self.key_arena
            .reserve(estimated_offices.saturating_mul(48).min(1usize << 30));
        self.key_offsets.reserve(estimated_offices);
        self.next_in_chain.reserve(estimated_offices);
    }

    pub(crate) fn push_unkeyed(&mut self, attrs: OfficeAttrs) -> Result<u32, &'static str> {
        if !self.key_index_dropped {
            if !self.offices.is_empty() {
                return Err("cannot mix keyed and unkeyed office inserts");
            }
            self.drop_key_index();
        }
        let next_idx = self.offices.len();
        if next_idx >= EMPTY_SLOT as usize {
            return Err("office dictionary capacity exceeded");
        }
        self.offices.push(attrs);
        Ok(next_idx as u32)
    }

    #[inline]
    pub(crate) fn attrs(&self, idx: u32) -> OfficeAttrs {
        self.offices[idx as usize]
    }

    #[inline]
    pub(crate) fn set_any_spec_set(&mut self, idx: u32, any_spec_set: u32) {
        self.offices[idx as usize].any_spec_set = any_spec_set;
    }

    #[inline]
    pub(crate) fn is_key_index_dropped(&self) -> bool {
        self.key_index_dropped
    }

    pub(crate) fn drop_key_index(&mut self) {
        self.key_arena = Vec::new();
        self.key_offsets = Vec::new();
        self.hash_heads = Vec::new();
        self.next_in_chain = Vec::new();
        self.key_index_dropped = true;
    }
}

#[derive(Default)]
pub(crate) struct NetDict {
    by_network_id: FastHashMap<i32, u32>,
    network_ids: Vec<i32>,
}

impl NetDict {
    pub(crate) fn intern(&mut self, network_id: i32) -> Result<u32, &'static str> {
        if network_id <= 0 {
            return Err("invalid non-positive network_id in network stats stream");
        }
        if let Some(&idx) = self.by_network_id.get(&network_id) {
            return Ok(idx);
        }
        let next = self.network_ids.len();
        if next >= EMPTY_SLOT as usize {
            return Err("network dictionary capacity exceeded");
        }
        let idx = next as u32;
        self.network_ids.push(network_id);
        self.by_network_id.insert(network_id, idx);
        Ok(idx)
    }

    pub(crate) fn len(&self) -> usize {
        self.network_ids.len()
    }

    #[inline]
    pub(crate) fn network_id(&self, idx: u32) -> i32 {
        self.network_ids[idx as usize]
    }
}

#[derive(Clone, Copy, Eq, PartialEq, Hash)]
pub(crate) struct SliceKey {
    len: u8,
    bytes: [u8; 16],
}

impl SliceKey {
    pub(crate) fn from_slice(raw: &[u8]) -> Result<Self, &'static str> {
        if !matches!(raw.len(), 4 | 8 | 16) {
            return Err("expected 4-, 8-, or 16-byte slice_id in PostgreSQL binary COPY stream");
        }
        let mut bytes = [0u8; 16];
        bytes[..raw.len()].copy_from_slice(raw);
        Ok(Self {
            len: raw.len() as u8,
            bytes,
        })
    }
}

#[derive(Default)]
pub(crate) struct SliceNetMap {
    primary: FastHashMap<(u16, SliceKey), u32>,
    overflow: FastHashMap<(u16, SliceKey), Vec<u32>>,
}

impl SliceNetMap {
    pub(crate) fn insert(&mut self, artifact_idx: u16, slice_id: SliceKey, net_idx: u32) {
        let key = (artifact_idx, slice_id);
        match self.primary.entry(key) {
            std::collections::hash_map::Entry::Vacant(slot) => {
                slot.insert(net_idx);
            }
            std::collections::hash_map::Entry::Occupied(existing) => {
                if *existing.get() != net_idx {
                    let extra = self.overflow.entry(key).or_default();
                    if !extra.contains(&net_idx) {
                        extra.push(net_idx);
                    }
                }
            }
        }
    }

    #[inline]
    pub(crate) fn primary_net(&self, artifact_idx: u16, slice_id: SliceKey) -> Option<u32> {
        self.primary.get(&(artifact_idx, slice_id)).copied()
    }

    #[inline]
    pub(crate) fn extra_nets(&self, artifact_idx: u16, slice_id: SliceKey) -> &[u32] {
        self.overflow
            .get(&(artifact_idx, slice_id))
            .map(Vec::as_slice)
            .unwrap_or(&[])
    }

    pub(crate) fn clear(&mut self) {
        self.primary = FastHashMap::default();
        self.overflow = FastHashMap::default();
    }
}

#[inline]
pub(crate) fn parse_five_digit_code(bytes: &[u8]) -> Result<u32, &'static str> {
    if bytes.len() != 5 || !bytes.iter().all(u8::is_ascii_digit) {
        return Err("expected 5-digit numeric code in office stream");
    }
    let mut parsed = 0u32;
    for &digit in bytes {
        parsed = parsed * 10 + u32::from(digit - b'0');
    }
    Ok(parsed)
}

/// Strip leading and trailing ASCII space (0x20) bytes, matching PostgreSQL 1-arg btrim().
#[inline]
pub(crate) fn pg_btrim_spaces(bytes: &[u8]) -> &[u8] {
    let mut start = 0usize;
    let mut end = bytes.len();
    while start < end && bytes[start] == b' ' {
        start += 1;
    }
    while end > start && bytes[end - 1] == b' ' {
        end -= 1;
    }
    &bytes[start..end]
}

/// Parse an exact 5-ASCII-digit code, returning NO_FIVE_DIGIT for non-matching raw inputs.
#[inline]
pub(crate) fn parse_five_digit_opt(bytes: &[u8]) -> u32 {
    if bytes.len() != 5 || !bytes.iter().all(u8::is_ascii_digit) {
        return NO_FIVE_DIGIT;
    }
    let mut parsed = 0u32;
    for &digit in bytes {
        parsed = parsed * 10 + u32::from(digit - b'0');
    }
    parsed
}

/// Match COALESCE(NULLIF(btrim(zip5), ''), left(COALESCE(btrim(postal_code), ''), 5)) ~ '^[0-9]{5}$'.
#[inline]
pub(crate) fn parse_office_zip5(zip5_opt: Option<&[u8]>, postal_opt: Option<&[u8]>) -> u32 {
    let trimmed_zip = zip5_opt.map(pg_btrim_spaces).filter(|s| !s.is_empty());
    if let Some(zip_bytes) = trimmed_zip {
        return parse_five_digit_opt(zip_bytes);
    }
    let Some(postal_bytes) = postal_opt.map(pg_btrim_spaces) else {
        return NO_FIVE_DIGIT;
    };
    if postal_bytes.len() < 5 {
        return NO_FIVE_DIGIT;
    }
    parse_five_digit_opt(&postal_bytes[..5])
}

/// Parse 1..=18 ASCII digits into i64, matching provider_id ~ '^[0-9]{1,18}$' and provider_id::bigint.
#[inline]
pub(crate) fn parse_po_npi_ascii(bytes: &[u8]) -> Option<i64> {
    if bytes.is_empty() || bytes.len() > 18 || !bytes.iter().all(u8::is_ascii_digit) {
        return None;
    }
    let mut parsed = 0i64;
    for &digit in bytes {
        parsed = parsed * 10 + i64::from(digit - b'0');
    }
    Some(parsed)
}
