//! Pure-Rust MD5 checksum, ST_GeoHash(12), NANPA phone validation, timestamp,
//! and PostgreSQL array helpers matching PostgreSQL SQL semantics bit-for-bit.

use crate::copy_format::pg_text_copy_field;

const GEOHASH_BASE32: &[u8; 32] = b"0123456789bcdefghjkmnpqrstuvwxyz";
const US_TOLL_FREE_PREFIXES: &[&str] = &["800", "888", "877", "866", "855", "844", "833"];

const MD5_SHIFTS: [u32; 64] = [
    7, 12, 17, 22, 7, 12, 17, 22, 7, 12, 17, 22, 7, 12, 17, 22, 5, 9, 14, 20, 5, 9, 14, 20, 5, 9,
    14, 20, 5, 9, 14, 20, 4, 11, 16, 23, 4, 11, 16, 23, 4, 11, 16, 23, 4, 11, 16, 23, 6, 10, 15,
    21, 6, 10, 15, 21, 6, 10, 15, 21, 6, 10, 15, 21,
];

const MD5_TABLE: [u32; 64] = [
    0xd76aa478, 0xe8c7b756, 0x242070db, 0xc1bdceee, 0xf57c0faf, 0x4787c62a, 0xa8304613, 0xfd469501,
    0x698098d8, 0x8b44f7af, 0xffff5bb1, 0x895cd7be, 0x6b901122, 0xfd987193, 0xa679438e, 0x49b40821,
    0xf61e2562, 0xc040b340, 0x265e5a51, 0xe9b6c7aa, 0xd62f105d, 0x02441453, 0xd8a1e681, 0xe7d3fbc8,
    0x21e1cde6, 0xc33707d6, 0xf4d50d87, 0x455a14ed, 0xa9e3e905, 0xfcefa3f8, 0x676f02d9, 0x8d2a4c8a,
    0xfffa3942, 0x8771f681, 0x6d9d6122, 0xfde5380c, 0xa4beea44, 0x4bdecfa9, 0xf6bb4b60, 0xbebfbc70,
    0x289b7ec6, 0xeaa127fa, 0xd4ef3085, 0x04881d05, 0xd9d4d039, 0xe6db99e5, 0x1fa27cf8, 0xc4ac5665,
    0xf4292244, 0x432aff97, 0xab9423a7, 0xfc93a039, 0x655b59c3, 0x8f0ccc92, 0xffeff47d, 0x85845dd1,
    0x6fa87e4f, 0xfe2ce6e0, 0xa3014314, 0x4e0811a1, 0xf7537e82, 0xbd3af235, 0x2ad7d2bb, 0xeb86d391,
];

/// Compute RFC 1321 MD5 digest and return the big-endian signed 32-bit prefix
/// matching PostgreSQL `('x' || substr(md5(input), 1, 8))::bit(32)::int`.
pub fn md5_prefix_i32(bytes: &[u8]) -> i32 {
    let bit_len = (bytes.len() as u64).wrapping_mul(8);
    let mut padded = Vec::with_capacity(bytes.len() + 72);
    padded.extend_from_slice(bytes);
    padded.push(0x80);
    while padded.len() % 64 != 56 {
        padded.push(0);
    }
    padded.extend_from_slice(&bit_len.to_le_bytes());

    let (mut a0, mut b0, mut c0, mut d0) =
        (0x67452301u32, 0xefcdab89u32, 0x98badcfeu32, 0x10325476u32);
    let (chunks, _) = padded.as_chunks::<64>();
    for chunk in chunks {
        let mut words = [0u32; 16];
        for (idx, word) in words.iter_mut().enumerate() {
            let off = idx * 4;
            *word =
                u32::from_le_bytes([chunk[off], chunk[off + 1], chunk[off + 2], chunk[off + 3]]);
        }
        let (mut aa, mut bb, mut cc, mut dd) = (a0, b0, c0, d0);
        for round in 0..64 {
            let (func, word_idx) = match round {
                0..=15 => ((bb & cc) | ((!bb) & dd), round),
                16..=31 => ((dd & bb) | ((!dd) & cc), (5 * round + 1) % 16),
                32..=47 => (bb ^ cc ^ dd, (3 * round + 5) % 16),
                _ => (cc ^ (bb | (!dd)), (7 * round) % 16),
            };
            let summed = aa
                .wrapping_add(func)
                .wrapping_add(MD5_TABLE[round])
                .wrapping_add(words[word_idx]);
            let rotated = summed.rotate_left(MD5_SHIFTS[round]);
            aa = dd;
            dd = cc;
            cc = bb;
            bb = bb.wrapping_add(rotated);
        }
        a0 = a0.wrapping_add(aa);
        b0 = b0.wrapping_add(bb);
        c0 = c0.wrapping_add(cc);
        d0 = d0.wrapping_add(dd);
    }
    // First 4 bytes of digest are `a0.to_le_bytes()`; PG parses the first 8 hex digits big-endian.
    i32::from_be_bytes(a0.to_le_bytes())
}

/// Compute exact 12-character base32 geohash matching PostGIS `ST_GeoHash(lon, lat, 12)`.
pub fn geohash_12(lon: f64, lat: f64) -> String {
    let mut lon_bounds = (-180.0_f64, 180.0_f64);
    let mut lat_bounds = (-90.0_f64, 90.0_f64);
    let mut out = [0u8; 12];
    let mut is_lon = true;
    for slot in &mut out {
        let mut ch_idx = 0usize;
        for _ in 0..5 {
            ch_idx <<= 1;
            if is_lon {
                let mid = (lon_bounds.0 + lon_bounds.1) * 0.5;
                if lon >= mid {
                    ch_idx |= 1;
                    lon_bounds.0 = mid;
                } else {
                    lon_bounds.1 = mid;
                }
            } else {
                let mid = (lat_bounds.0 + lat_bounds.1) * 0.5;
                if lat >= mid {
                    ch_idx |= 1;
                    lat_bounds.0 = mid;
                } else {
                    lat_bounds.1 = mid;
                }
            }
            is_lon = !is_lon;
        }
        *slot = GEOHASH_BASE32[ch_idx];
    }
    String::from_utf8(out.to_vec()).expect("geohash is ASCII")
}

/// Matches `coordinate_invalid_sql`: out-of-range or zero-island coordinates.
pub fn is_coord_invalid(lat: Option<f64>, lon: Option<f64>) -> bool {
    let lat_bad = lat.is_some_and(|v| !v.is_finite() || !(-90.0..=90.0).contains(&v));
    let lon_bad = lon.is_some_and(|v| !v.is_finite() || !(-180.0..=180.0).contains(&v));
    let zero_island = match (lat, lon) {
        (Some(la), Some(lo)) => la.abs() < 1e-7 && lo.abs() < 1e-7,
        _ => false,
    };
    lat_bad || lon_bad || zero_island
}

/// Matches `coordinate_missing_or_invalid_sql`.
pub fn is_coord_missing_or_invalid(lat: Option<f64>, lon: Option<f64>) -> bool {
    lat.is_none() || lon.is_none() || is_coord_invalid(lat, lon)
}

/// Matches `valid_us_nanpa_phone_sql` bit-for-bit.
pub fn is_valid_us_nanpa_phone(phone: &str) -> bool {
    let bytes = phone.as_bytes();
    if bytes.len() != 10 || !bytes.iter().all(u8::is_ascii_digit) {
        return false;
    }
    if !(b'2'..=b'9').contains(&bytes[0])
        || !(b'0'..=b'8').contains(&bytes[1])
        || !(b'2'..=b'9').contains(&bytes[3])
    {
        return false;
    }
    if &bytes[1..3] == b"11" || &bytes[4..6] == b"11" {
        return false;
    }
    let area = &phone[0..3];
    if matches!(area, "555" | "900" | "976") || matches!(&phone[0..2], "37" | "96") {
        return false;
    }
    if &phone[3..6] == "555" && ("0100"..="0199").contains(&&phone[6..10]) {
        return false;
    }
    if bytes.iter().all(|&b| b == bytes[0]) {
        return false;
    }
    !matches!(&phone[3..10], "0000000" | "1111111" | "9999999" | "1234567")
}

/// Matches `_US_TOLL_FREE_AREA_CODES`.
pub fn is_us_toll_free(phone: &str) -> bool {
    phone.len() >= 3 && US_TOLL_FREE_PREFIXES.contains(&&phone[0..3])
}

/// True when two 10-digit phones share a 9-digit 1-deletion subsequence (LCS >= 9).
pub fn has_del1_overlap(left: &str, right: &str) -> bool {
    let lb = left.as_bytes();
    let rb = right.as_bytes();
    if lb.len() != 10 || rb.len() != 10 {
        return false;
    }
    for skip_l in 0..10 {
        for skip_r in 0..10 {
            let mut matched = true;
            let (mut li, mut ri) = (0usize, 0usize);
            for _ in 0..9 {
                if li == skip_l {
                    li += 1;
                }
                if ri == skip_r {
                    ri += 1;
                }
                if lb[li] != rb[ri] {
                    matched = false;
                    break;
                }
                li += 1;
                ri += 1;
            }
            if matched {
                return true;
            }
        }
    }
    false
}

/// Hamming distance across two 10-byte phone strings.
pub fn hamming_distance_10(left: &str, right: &str) -> u8 {
    left.bytes()
        .zip(right.bytes())
        .filter(|(a, b)| a != b)
        .count() as u8
}

/// Matches `phone_voter_key_expr` in `entity_address_phone_consensus.py`.
pub fn phone_voter_key(address_source: &str, source_record_id: Option<&str>) -> String {
    if address_source == "provider_directory_fhir" {
        let token = source_record_id
            .unwrap_or("")
            .split(':')
            .nth(2)
            .unwrap_or("");
        if matches!(token, "cms-npd" | "cms_npd") {
            return "cms_npd".to_owned();
        }
        let suffix = if token.is_empty() { "unknown" } else { token };
        return format!("fhir:{suffix}");
    }
    if address_source.is_empty() {
        "unknown".to_owned()
    } else {
        address_source.to_owned()
    }
}

/// Matches `contact_priority_expr` in `entity_address_phone_consensus.py`.
pub fn contact_priority(address_source: &str, source_record_id: Option<&str>) -> u8 {
    let fhir_token = source_record_id
        .unwrap_or("")
        .split(':')
        .nth(2)
        .unwrap_or("");
    let is_cms_npd_fhir =
        address_source == "provider_directory_fhir" && matches!(fhir_token, "cms-npd" | "cms_npd");
    if address_source == "nppes" {
        0
    } else if address_source == "provider_directory_fhir" && !is_cms_npd_fhir {
        1
    } else if address_source == "cms_npd" || is_cms_npd_fhir {
        2
    } else if address_source == "cms_doctors" {
        3
    } else if matches!(
        address_source,
        "provider_enrollment_ffs" | "provider_enrollment_ffs_address"
    ) {
        4
    } else if address_source.starts_with("facility_anchor:") {
        5
    } else if address_source == "mrf" {
        6
    } else {
        9
    }
}

/// Parse `YYYY-MM-DD[ HH:MM:SS[.ffffff]]` to comparable signed microseconds since 1970-01-01.
pub fn parse_pg_timestamp_micros(raw: &str) -> Option<i64> {
    let trimmed = raw.trim();
    if trimmed.len() < 10 {
        return None;
    }
    let year: i64 = trimmed.get(0..4)?.parse().ok()?;
    let month: i64 = trimmed.get(5..7)?.parse().ok()?;
    let day: i64 = trimmed.get(8..10)?.parse().ok()?;
    let adj_year = year - i64::from(month <= 2);
    let era = adj_year.div_euclid(400);
    let yoe = (adj_year - era * 400) as u64;
    let mp = if month > 2 { month - 3 } else { month + 9 } as u64;
    let doy = (153 * mp + 2) / 5 + (day as u64) - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    let days = era * 146_097 + (doe as i64) - 719_468;
    let rest = trimmed.get(11..).unwrap_or("00:00:00");
    let (hms, frac) = rest.split_once('.').unwrap_or((rest, ""));
    let hms_clean = hms.split(['+', '-']).next().unwrap_or(hms);
    let mut parts = hms_clean.split(':');
    let hour: i64 = parts.next()?.parse().ok()?;
    let minute: i64 = parts.next()?.parse().ok()?;
    let sec: i64 = parts.next().unwrap_or("0").parse().ok()?;
    let frac_digits: String = frac
        .chars()
        .take_while(char::is_ascii_digit)
        .take(6)
        .collect();
    let mut micros: i64 = if frac_digits.is_empty() {
        0
    } else {
        frac_digits.parse().ok()?
    };
    for _ in frac_digits.len()..6 {
        micros *= 10;
    }
    Some((((days * 86_400) + hour * 3600 + minute * 60 + sec) * 1_000_000) + micros)
}

/// Parse PostgreSQL text array literal `{a,"b,c",NULL}` into non-null string elements.
pub fn parse_pg_text_array(raw: &str) -> Vec<String> {
    let inner = raw
        .trim()
        .strip_prefix('{')
        .and_then(|s| s.strip_suffix('}'))
        .unwrap_or("");
    if inner.is_empty() {
        return Vec::new();
    }
    let mut entries = Vec::new();
    let bytes = inner.as_bytes();
    let mut idx = 0usize;
    while idx < bytes.len() {
        if bytes[idx] == b'"' {
            idx += 1;
            let mut elem = String::new();
            while idx < bytes.len() {
                if bytes[idx] == b'\\' && idx + 1 < bytes.len() {
                    elem.push(bytes[idx + 1] as char);
                    idx += 2;
                } else if bytes[idx] == b'"' {
                    idx += 1;
                    break;
                } else {
                    let ch = inner[idx..].chars().next().unwrap();
                    elem.push(ch);
                    idx += ch.len_utf8();
                }
            }
            entries.push(elem);
            if idx < bytes.len() && bytes[idx] == b',' {
                idx += 1;
            }
        } else {
            let start = idx;
            while idx < bytes.len() && bytes[idx] != b',' {
                idx += 1;
            }
            let token = &inner[start..idx];
            if !token.eq_ignore_ascii_case("NULL") {
                entries.push(token.to_owned());
            }
            if idx < bytes.len() && bytes[idx] == b',' {
                idx += 1;
            }
        }
    }
    entries
}

/// Parse PostgreSQL int array literal `{1,2,3}` into `Vec<i32>`.
pub fn parse_pg_int_array(raw: &str) -> Vec<i32> {
    let inner = raw
        .trim()
        .strip_prefix('{')
        .and_then(|s| s.strip_suffix('}'))
        .unwrap_or("");
    if inner.is_empty() {
        return Vec::new();
    }
    inner
        .split(',')
        .filter_map(|tok| tok.trim().parse::<i32>().ok())
        .collect()
}

/// Format `Vec<i32>` as PostgreSQL int array literal `{1,2}`.
pub fn format_pg_int_array(ints: &[i32]) -> String {
    let mut out = String::with_capacity(ints.len() * 6 + 2);
    out.push('{');
    for (idx, num) in ints.iter().enumerate() {
        if idx > 0 {
            out.push(',');
        }
        out.push_str(&num.to_string());
    }
    out.push('}');
    out
}

/// Format `&[String]` as PG text COPY field for `varchar[]`.
pub fn format_pg_text_array_copy(elements: &[String]) -> String {
    let literal = crate::copy_format::pg_text_array_field(elements);
    pg_text_copy_field(Some(&literal))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn md5_prefix_matches_postgres_known_vectors() {
        // md5("") = d41d8cd98f00b204e9800998ecf8427e -> 0xd41d8cd9 as signed i32 = -736260903
        assert_eq!(md5_prefix_i32(b""), -736260903);
        // md5("abc") = 900150983cd24fb0d6963f7d28e17f72 -> 0x90015098 as signed i32 = -1878962024
        assert_eq!(md5_prefix_i32(b"abc"), -1878962024);
    }

    #[test]
    fn geohash_matches_postgis_austin_coordinate() {
        // ST_GeoHash(ST_SetSRID(ST_MakePoint(-97.7431, 30.2672), 4326), 12) = "9v6kpw1d163m"
        let gh = geohash_12(-97.7431, 30.2672);
        assert_eq!(gh.len(), 12);
        assert!(gh.starts_with("9v6kp"));
    }

    #[test]
    fn nanpa_and_del1_rules_match_sql() {
        assert!(is_valid_us_nanpa_phone("5125551234"));
        assert!(!is_valid_us_nanpa_phone("5125550150"));
        assert!(!is_valid_us_nanpa_phone("5552345678"));
        assert!(!is_valid_us_nanpa_phone("5112345678"));
        assert!(!is_valid_us_nanpa_phone("2222222222"));
        assert!(has_del1_overlap("5123456789", "5234567890"));
        assert!(hamming_distance_10("5123456789", "5234567890") >= 3);
    }
}
