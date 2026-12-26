// Licensed under the HealthPorta Non-Commercial License (see LICENSE).
//! Native 64-way merge SHA-256 computation for ordered v2 `network_slice_ref` binary COPY streams.

use crate::fhir_typed_mapping::write_hex_digest;
use crate::network_slice_hasher::{hex_digest, push_copy_header, push_copy_trailer, BUCKET_COUNT};
use sha2::{Digest, Sha256};

const NO_BUCKET: u8 = u8::MAX;
const REF_DIGEST_ROW_BYTES: usize = 138;
const _: () = assert!(BUCKET_COUNT.is_power_of_two());

/// Compact per-slice metadata retained per bucket to hash ordered `network_slice_ref` binary COPY output.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct CompactRefDigestEntry {
    pub(crate) network_id: i32,
    pub(crate) row_count: i64,
    pub(crate) slice_id: [u8; 16],
    pub(crate) content_digest: [u8; 32],
}

#[inline]
fn pick_winner(
    left: u8,
    right: u8,
    buckets: &[&[CompactRefDigestEntry]; BUCKET_COUNT],
    cursors: &[usize; BUCKET_COUNT],
) -> u8 {
    match (left, right) {
        (NO_BUCKET, b) => b,
        (a, NO_BUCKET) => a,
        (a, b) => {
            let net_a = buckets[a as usize][cursors[a as usize]].network_id;
            let net_b = buckets[b as usize][cursors[b as usize]].network_id;
            if net_a <= net_b {
                a
            } else {
                b
            }
        }
    }
}

#[inline]
fn encode_ref_digest_row(
    row_buf: &mut [u8; REF_DIGEST_ROW_BYTES],
    bucket_idx: i32,
    artifact_uuid: &[u8; 16],
    entry: &CompactRefDigestEntry,
) {
    let mut hex_buf = [0u8; 64];
    write_hex_digest(&mut hex_buf, &entry.content_digest);
    row_buf[0..2].copy_from_slice(&6i16.to_be_bytes());
    row_buf[2..6].copy_from_slice(&4i32.to_be_bytes());
    row_buf[6..10].copy_from_slice(&entry.network_id.to_be_bytes());
    row_buf[10..14].copy_from_slice(&4i32.to_be_bytes());
    row_buf[14..18].copy_from_slice(&bucket_idx.to_be_bytes());
    row_buf[18..22].copy_from_slice(&16i32.to_be_bytes());
    row_buf[22..38].copy_from_slice(artifact_uuid);
    row_buf[38..42].copy_from_slice(&16i32.to_be_bytes());
    row_buf[42..58].copy_from_slice(&entry.slice_id);
    row_buf[58..62].copy_from_slice(&8i32.to_be_bytes());
    row_buf[62..70].copy_from_slice(&entry.row_count.to_be_bytes());
    row_buf[70..74].copy_from_slice(&64i32.to_be_bytes());
    row_buf[74..138].copy_from_slice(&hex_buf);
}

/// Merge 64 per-bucket `network_id`-sorted slices in exact `(network_id ASC, office_bucket ASC)`
/// order and return the lowercase SHA-256 hex digest of the PostgreSQL binary `COPY` stream:
/// `SELECT network_id,office_bucket,artifact_candidate_id,slice_id,row_count,content_sha256`.
pub(crate) fn merge_and_hash_v2_slice_refs(
    slots: &[Option<Vec<CompactRefDigestEntry>>],
    artifact_uuid: &[u8; 16],
) -> Result<String, &'static str> {
    if slots.len() != BUCKET_COUNT {
        return Err("compiled slice digests not initialized");
    }
    let mut buckets: [&[CompactRefDigestEntry]; BUCKET_COUNT] = [&[]; BUCKET_COUNT];
    for (bucket_idx, slot) in slots.iter().enumerate() {
        let entries = slot
            .as_deref()
            .ok_or("all 64 office buckets must be compiled before finishing slice digest")?;
        buckets[bucket_idx] = entries;
    }
    let mut cursors = [0usize; BUCKET_COUNT];
    let mut tree = [NO_BUCKET; 2 * BUCKET_COUNT];
    for (bucket_idx, entries) in buckets.iter().enumerate() {
        if !entries.is_empty() {
            tree[BUCKET_COUNT + bucket_idx] = bucket_idx as u8;
        }
    }
    for node in (1..BUCKET_COUNT).rev() {
        tree[node] = pick_winner(tree[node * 2], tree[node * 2 + 1], &buckets, &cursors);
    }

    let mut header = Vec::with_capacity(19);
    push_copy_header(&mut header);
    let mut hasher = Sha256::new();
    hasher.update(&header);

    let mut row_buf = [0u8; REF_DIGEST_ROW_BYTES];
    while tree[1] != NO_BUCKET {
        let winner = tree[1] as usize;
        let cursor = cursors[winner];
        let entry = &buckets[winner][cursor];
        encode_ref_digest_row(&mut row_buf, winner as i32, artifact_uuid, entry);
        hasher.update(row_buf);

        let next_cursor = cursor + 1;
        cursors[winner] = next_cursor;
        let leaf = BUCKET_COUNT + winner;
        tree[leaf] = if next_cursor < buckets[winner].len() {
            winner as u8
        } else {
            NO_BUCKET
        };
        let mut node = leaf / 2;
        while node > 0 {
            tree[node] = pick_winner(tree[node * 2], tree[node * 2 + 1], &buckets, &cursors);
            node /= 2;
        }
    }

    let mut trailer = Vec::with_capacity(2);
    push_copy_trailer(&mut trailer);
    hasher.update(&trailer);
    let digest = hasher.finalize();
    Ok(hex_digest(&digest))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn reference_hash(
        slots: &[Option<Vec<CompactRefDigestEntry>>],
        artifact_uuid: &[u8; 16],
    ) -> String {
        let mut flat: Vec<(i32, i32, CompactRefDigestEntry)> = Vec::new();
        for (bucket_idx, slot) in slots.iter().enumerate() {
            for &entry in slot.as_ref().unwrap() {
                flat.push((entry.network_id, bucket_idx as i32, entry));
            }
        }
        flat.sort_by_key(|&(net_id, bucket_idx, _)| (net_id, bucket_idx));
        let mut stream = Vec::new();
        push_copy_header(&mut stream);
        for (net_id, bucket_idx, entry) in flat {
            let mut row = [0u8; REF_DIGEST_ROW_BYTES];
            encode_ref_digest_row(&mut row, bucket_idx, artifact_uuid, &entry);
            assert_eq!(i32::from_be_bytes([row[6], row[7], row[8], row[9]]), net_id);
            stream.extend_from_slice(&row);
        }
        push_copy_trailer(&mut stream);
        let digest = Sha256::digest(&stream);
        hex_digest(&digest)
    }

    #[test]
    fn merge_matches_flat_sort_across_empty_ties_and_boundaries() {
        let artifact_uuid = [0x42u8; 16];
        let empty = vec![Some(Vec::new()); BUCKET_COUNT];
        assert_eq!(
            merge_and_hash_v2_slice_refs(&empty, &artifact_uuid).unwrap(),
            reference_hash(&empty, &artifact_uuid)
        );

        let mut missing = empty.clone();
        missing[17] = None;
        assert!(merge_and_hash_v2_slice_refs(&missing, &artifact_uuid).is_err());

        let mut populated: Vec<Option<Vec<CompactRefDigestEntry>>> =
            (0..BUCKET_COUNT).map(|_| Some(Vec::new())).collect();
        for (bucket_idx, slot) in populated.iter_mut().enumerate() {
            let entries = slot.as_mut().unwrap();
            for net_id in [1, 7, 777, 100_000, i32::MAX] {
                if (bucket_idx + (net_id as usize)).is_multiple_of(2) {
                    entries.push(CompactRefDigestEntry {
                        network_id: net_id,
                        row_count: (bucket_idx as i64) + 1,
                        slice_id: [bucket_idx as u8; 16],
                        content_digest: [(net_id & 0xff) as u8; 32],
                    });
                }
            }
        }
        assert_eq!(
            merge_and_hash_v2_slice_refs(&populated, &artifact_uuid).unwrap(),
            reference_hash(&populated, &artifact_uuid)
        );
    }
}
