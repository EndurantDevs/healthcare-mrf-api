//! Building-identity V3 key normalization shared across Rust, Python, and SQL.
//!
//! Consolidates inline suite variants, apostrophes, hyphenated Queens house
//! numbers, alphanumeric unit-suffixed house numbers, Midwest grid house
//! numbers, directional street names, `Saint`/`Mount`/`Fort` two-word street
//! prefixes, and road-word abbreviations onto one deterministic building key.

pub const BUILDING_IDENTITY_VERSION: u32 = 3;

const DIRECTIONAL_TOKENS: &[&str] = &[
    "N",
    "S",
    "E",
    "W",
    "NE",
    "NW",
    "SE",
    "SW",
    "NORTH",
    "SOUTH",
    "EAST",
    "WEST",
    "NORTHEAST",
    "NORTHWEST",
    "SOUTHEAST",
    "SOUTHWEST",
];

const SUITE_STOP_TOKENS: &[&str] = &[
    "STE",
    "SUITE",
    "APT",
    "APARTMENT",
    "UNIT",
    "BLDG",
    "BUILDING",
    "FL",
    "FLOOR",
    "RM",
    "ROOM",
    "DEPT",
    "DEPARTMENT",
    "OFC",
    "OFFICE",
    "STOP",
    "BOX",
    "PO",
    "POBOX",
    "NO",
    "NUM",
    "NUMBER",
    "LOT",
    "SPC",
    "SPACE",
    "TRLR",
    "TRAILER",
    "BSMT",
    "BASEMENT",
    "LBBY",
    "LOBBY",
    "LOWR",
    "LOWER",
    "PH",
    "PENTHOUSE",
    "REAR",
    "SIDE",
    "UPPR",
    "UPPER",
    "HNGR",
    "HANGAR",
    "KEY",
    "PIER",
    "SLIP",
    "WING",
    "TOWER",
    "TWR",
    "ANNEX",
    "PAVILION",
    "PAV",
];

const NON_STREET_LEAD_TOKENS: &[&str] = &[
    "STE",
    "SUITE",
    "APT",
    "APARTMENT",
    "UNIT",
    "BOX",
    "PO",
    "POBOX",
];

const PURE_ROAD_SUFFIX_TOKENS: &[&str] = &[
    "ST",
    "STREET",
    "AVE",
    "AVENUE",
    "RD",
    "ROAD",
    "BLVD",
    "BOULEVARD",
    "DR",
    "DRIVE",
    "LN",
    "LANE",
    "CT",
    "COURT",
    "PL",
    "PLACE",
    "PKWY",
    "PARKWAY",
    "PKY",
    "HWY",
    "HIGHWAY",
    "WAY",
    "CIR",
    "CIRCLE",
    "TER",
    "TERRACE",
    "TRL",
    "TRAIL",
    "SQ",
    "SQUARE",
    "LOOP",
    "EXPY",
    "EXPRESSWAY",
    "FWY",
    "FREEWAY",
    "PIKE",
    "PLZ",
    "PLAZA",
    "ALY",
    "ALLEY",
    "TPKE",
    "TURNPIKE",
    "BYP",
    "BYPASS",
    "CSWY",
    "CAUSEWAY",
];

#[inline]
fn canonical_primary_token(token: &str) -> &str {
    match token {
        "FIRST" => "1ST",
        "SECOND" => "2ND",
        "THIRD" => "3RD",
        "FOURTH" => "4TH",
        "FIFTH" => "5TH",
        "SIXTH" => "6TH",
        "SEVENTH" => "7TH",
        "EIGHTH" => "8TH",
        "NINTH" => "9TH",
        "TENTH" => "10TH",
        "ONE" => "1",
        "TWO" => "2",
        "THREE" => "3",
        "FOUR" => "4",
        "FIVE" => "5",
        "SIX" => "6",
        "SEVEN" => "7",
        "EIGHT" => "8",
        "NINE" => "9",
        "TEN" => "10",
        "ELEVEN" => "11",
        "TWELVE" => "12",
        "THIRTEEN" => "13",
        "FOURTEEN" => "14",
        "FIFTEEN" => "15",
        "SIXTEEN" => "16",
        "SAINT" => "ST",
        "MOUNT" => "MT",
        "FORT" => "FT",
        "HIGHWAY" => "HWY",
        "PARKWAY" | "PKY" => "PKWY",
        "FREEWAY" => "FWY",
        "EXPRESSWAY" => "EXPY",
        "BOULEVARD" => "BLVD",
        "AVENUE" => "AVE",
        "ROAD" => "RD",
        "DRIVE" => "DR",
        "STREET" => "ST",
        "ROUTE" | "RTE" => "RT",
        "CENTER" => "CTR",
        "CENTERS" => "CTRS",
        "TURNPIKE" => "TPKE",
        "CIRCLE" => "CIR",
        "COURT" => "CT",
        "LANE" => "LN",
        "PLACE" => "PL",
        "TERRACE" => "TER",
        "TRAIL" => "TRL",
        "SQUARE" => "SQ",
        "PLAZA" => "PLZ",
        "POINT" => "PT",
        "CREEK" => "CRK",
        "RIDGE" => "RDG",
        "VALLEY" => "VLY",
        "SPRING" => "SPG",
        "SPRINGS" => "SPGS",
        "HILL" => "HL",
        "HILLS" => "HLS",
        "LAKE" => "LK",
        "LAKES" => "LKS",
        "MOUNTAIN" => "MTN",
        "FOREST" => "FRST",
        "GROVE" => "GRV",
        "GARDEN" => "GDN",
        "GARDENS" => "GDNS",
        "MEADOW" => "MDW",
        "MEADOWS" => "MDWS",
        "STATION" => "STA",
        "VILLAGE" => "VLG",
        "HARBOR" => "HBR",
        "ISLAND" => "IS",
        "MANOR" => "MNR",
        "ESTATE" => "EST",
        "ESTATES" => "ESTS",
        "LANDING" => "LNDG",
        "CROSSING" => "XING",
        "NORTH" => "N",
        "SOUTH" => "S",
        "EAST" => "E",
        "WEST" => "W",
        "NORTHEAST" => "NE",
        "NORTHWEST" => "NW",
        "SOUTHEAST" => "SE",
        "SOUTHWEST" => "SW",
        _ => token,
    }
}

#[inline]
fn strip_leading_zeros(digits: &str) -> &str {
    let trimmed = digits.trim_start_matches('0');
    if trimmed.is_empty() {
        "0"
    } else {
        trimmed
    }
}

#[inline]
fn truncate_chars(text: &str, max_chars: usize) -> String {
    if text.len() <= max_chars {
        return text.to_owned();
    }
    text.chars().take(max_chars).collect()
}

fn extract_zip5(postal_code: Option<&str>) -> Option<[u8; 5]> {
    let pc = postal_code?;
    let mut zip5 = [0u8; 5];
    let mut zlen = 0usize;
    for &b in pc.as_bytes() {
        if b.is_ascii_digit() {
            zip5[zlen] = b;
            zlen += 1;
            if zlen == 5 {
                return Some(zip5);
            }
        }
    }
    None
}

fn is_grid_house_number(token: &str) -> bool {
    let bytes = token.as_bytes();
    if bytes.len() < 2 || !matches!(bytes[0], b'N' | b'S' | b'E' | b'W') {
        return false;
    }
    let mut idx = 1usize;
    let first_start = idx;
    while idx < bytes.len() && bytes[idx].is_ascii_digit() {
        idx += 1;
    }
    if idx == first_start {
        return false;
    }
    if idx == bytes.len() {
        return true;
    }
    if !matches!(bytes[idx], b'N' | b'S' | b'E' | b'W') {
        return false;
    }
    idx += 1;
    let second_start = idx;
    while idx < bytes.len() && bytes[idx].is_ascii_digit() {
        idx += 1;
    }
    idx > second_start && idx == bytes.len()
}

fn tokenize_alnum_ascii(text: &str) -> Vec<String> {
    let mut tokens = Vec::new();
    let mut cur = String::new();
    for ch in text.chars() {
        if ch.is_ascii_alphanumeric() {
            cur.push(ch.to_ascii_uppercase());
        } else if !cur.is_empty() {
            tokens.push(std::mem::take(&mut cur));
        }
    }
    if !cur.is_empty() {
        tokens.push(cur);
    }
    tokens
}

fn parse_hyphenated_house(cleaned: &str) -> Option<(String, &str)> {
    let bytes = cleaned.as_bytes();
    let mut idx = 0usize;
    let d1_start = idx;
    while idx < bytes.len() && bytes[idx].is_ascii_digit() {
        idx += 1;
    }
    if idx == d1_start {
        return None;
    }
    let d1 = &cleaned[d1_start..idx];
    while idx < bytes.len() && bytes[idx].is_ascii_whitespace() {
        idx += 1;
    }
    if idx >= bytes.len() || bytes[idx] != b'-' {
        return None;
    }
    idx += 1;
    while idx < bytes.len() && bytes[idx].is_ascii_whitespace() {
        idx += 1;
    }
    let d2_start = idx;
    while idx < bytes.len() && bytes[idx].is_ascii_digit() {
        idx += 1;
    }
    if idx == d2_start {
        return None;
    }
    let d2 = &cleaned[d2_start..idx];
    if idx < bytes.len() && bytes[idx].is_ascii_alphabetic() {
        idx += 1;
    }
    if idx < bytes.len() && (bytes[idx].is_ascii_alphanumeric() || bytes[idx] == b'-') {
        return None;
    }
    let house = format!("{}-{}", strip_leading_zeros(d1), strip_leading_zeros(d2));
    Some((house, &cleaned[idx..]))
}

fn parse_house_and_rest(cleaned: &str) -> Option<(String, Vec<String>)> {
    if let Some((house, tail)) = parse_hyphenated_house(cleaned) {
        return Some((house, tokenize_alnum_ascii(tail)));
    }
    let mut tokens = tokenize_alnum_ascii(cleaned);
    if tokens.is_empty() {
        return None;
    }
    let first = tokens.remove(0);
    let house = if first.bytes().all(|b| b.is_ascii_digit()) {
        strip_leading_zeros(&first).to_owned()
    } else if first.len() >= 2
        && first.as_bytes()[first.len() - 1].is_ascii_alphabetic()
        && first.as_bytes()[..first.len() - 1]
            .iter()
            .all(u8::is_ascii_digit)
    {
        strip_leading_zeros(&first[..first.len() - 1]).to_owned()
    } else if is_grid_house_number(&first) {
        first
    } else {
        return None;
    };
    Some((house, tokens))
}

#[inline]
fn is_prefix_partner(token: &str) -> bool {
    token
        .as_bytes()
        .first()
        .is_some_and(u8::is_ascii_alphabetic)
        && !SUITE_STOP_TOKENS.contains(&token)
        && !PURE_ROAD_SUFFIX_TOKENS.contains(&token)
        && !DIRECTIONAL_TOKENS.contains(&token)
}

fn extract_primary_street(tokens: &[String]) -> Option<String> {
    let mut idx = 0usize;
    while idx < tokens.len() {
        let tok = tokens[idx].as_str();
        let nxt = tokens.get(idx + 1).map(String::as_str);
        let nxt2 = tokens.get(idx + 2).map(String::as_str);
        if DIRECTIONAL_TOKENS.contains(&tok) {
            let is_st_prefix = nxt == Some("ST") && nxt2.is_some_and(is_prefix_partner);
            let is_dir_name = nxt.is_none()
                || (nxt.is_some_and(|w| PURE_ROAD_SUFFIX_TOKENS.contains(&w)) && !is_st_prefix);
            if is_dir_name {
                return Some(canonical_primary_token(tok).to_owned());
            }
            idx += 1;
            continue;
        }
        if NON_STREET_LEAD_TOKENS.contains(&tok) {
            return None;
        }
        if matches!(tok, "SAINT" | "ST" | "MOUNT" | "MT" | "FORT" | "FT")
            && let Some(word) = nxt
            && is_prefix_partner(word)
        {
            return Some(format!("{}_{word}", canonical_primary_token(tok)));
        }
        return Some(canonical_primary_token(tok).to_owned());
    }
    None
}

/// Consolidate inline suites, apostrophes, Queens/Midwest house numbers,
/// directional street names, two-word prefixes, and road abbreviations onto one
/// deterministic V3 building key matching Python and PostgreSQL SQL identically.
pub fn normalize_building_key(
    first_line: Option<&str>,
    postal_code: Option<&str>,
    fallback_key: Option<&str>,
) -> Option<String> {
    if let (Some(zip5), Some(line)) = (extract_zip5(postal_code), first_line)
        && !line.is_empty()
    {
        let stripped: String = line
            .chars()
            .filter(|&c| c != '\'' && c != '\u{2019}')
            .map(|c| c.to_ascii_uppercase())
            .collect();
        let trimmed = stripped.trim();
        if let Some((house, rest)) = parse_house_and_rest(trimmed)
            && let Some(primary) = extract_primary_street(&rest)
        {
            let zip_str = std::str::from_utf8(&zip5).unwrap_or("");
            let out = format!("{house}|{primary}|{zip_str}");
            return Some(truncate_chars(&out, 128));
        }
    }

    let fb = fallback_key.unwrap_or("").trim();
    if !fb.is_empty() {
        let out = format!("uuid:{}", fb.to_ascii_lowercase());
        return Some(truncate_chars(&out, 128));
    }
    None
}
