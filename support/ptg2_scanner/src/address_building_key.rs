//! Building-identity V4 key normalization and site-compatibility signatures shared
//! across Rust, Python, and PostgreSQL SQL.

pub const BUILDING_IDENTITY_VERSION: u32 = 4;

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
    "PMB",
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

const ROUTE_WORDS: &[&str] = &["HIGHWAY", "HWY", "ROUTE", "RTE", "RT"];
const STATE_ROUTE_WORDS: &[&str] = &["ROUTE", "RTE", "RT", "ROAD", "RD", "HIGHWAY", "HWY"];
const COUNTY_ROUTE_WORDS: &[&str] = &["ROAD", "RD", "ROUTE", "RTE", "RT", "HIGHWAY", "HWY"];
const FM_ROUTE_WORDS: &[&str] = &["RD", "ROAD", "HWY", "HIGHWAY"];
const ROUTE_HASH_PREFIXES: &[&str] = &[
    "ROUTE",
    "RTE",
    "RT",
    "HWY",
    "HIGHWAY",
    "US",
    "SR",
    "SH",
    "CR",
    "FM",
    "RM",
    "IH",
    "INTERSTATE",
    "I",
    "RR",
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

fn canon_single_route_num(token: &str) -> Option<String> {
    let bytes = token.as_bytes();
    if bytes.is_empty() || !bytes[0].is_ascii_digit() {
        return None;
    }
    let mut split = 0usize;
    while split < bytes.len() && bytes[split].is_ascii_digit() {
        split += 1;
    }
    let suffix = &token[split..];
    if suffix.len() > 1 || (suffix.len() == 1 && !suffix.as_bytes()[0].is_ascii_uppercase()) {
        return None;
    }
    let digits = strip_leading_zeros(&token[..split]);
    Some(format!("{digits}{suffix}"))
}

fn canon_route_num(token: &str) -> Option<String> {
    if !token.as_bytes().contains(&b'_') {
        return canon_single_route_num(token);
    }
    let mut out = String::with_capacity(token.len());
    for (idx, part) in token.split('_').enumerate() {
        let canon = canon_single_route_num(part)?;
        if idx > 0 {
            out.push('_');
        }
        out.push_str(&canon);
    }
    Some(out)
}

fn is_partner_excluded(token: &str) -> bool {
    SUITE_STOP_TOKENS.contains(&token)
        || PURE_ROAD_SUFFIX_TOKENS.contains(&token)
        || DIRECTIONAL_TOKENS.contains(&token)
}

fn canon_county_id(token: &str) -> Option<String> {
    if let Some(num) = canon_route_num(token) {
        return Some(num);
    }
    if (1..=2).contains(&token.len())
        && token.bytes().all(|b| b.is_ascii_uppercase())
        && !is_partner_excluded(token)
    {
        return Some(token.to_owned());
    }
    None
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

fn is_dotted_route_pair(p1: u8, p2: u8) -> bool {
    matches!(
        (p1, p2),
        (b'U', b'S')
            | (b'S', b'R')
            | (b'C', b'R')
            | (b'F', b'M')
            | (b'S', b'H')
            | (b'R', b'M')
            | (b'I', b'H')
            | (b'N', b'E')
            | (b'N', b'W')
            | (b'S', b'E')
            | (b'S', b'W')
    )
}

fn collapse_dotted_routes(input: &str) -> String {
    if !input.as_bytes().contains(&b'.') {
        return input.to_owned();
    }
    let bytes = input.as_bytes();
    let mut out = String::with_capacity(input.len() + 4);
    let mut idx = 0usize;
    while idx < bytes.len() {
        let prev_ok = idx == 0 || !bytes[idx - 1].is_ascii_alphanumeric();
        if prev_ok && idx + 1 < bytes.len() && bytes[idx + 1] == b'.' {
            let mut second_idx = idx + 2;
            while second_idx < bytes.len() && bytes[second_idx].is_ascii_whitespace() {
                second_idx += 1;
            }
            if second_idx < bytes.len() && is_dotted_route_pair(bytes[idx], bytes[second_idx]) {
                let after_pair = second_idx + 1;
                let has_trailing_dot = after_pair < bytes.len() && bytes[after_pair] == b'.';
                let matched = if has_trailing_dot {
                    let after_dot = after_pair + 1;
                    // Block single-initial continuations like `U.S.A.` / `U.S.A `, allow `N.W.Main` and `U.S. 20`.
                    after_dot >= bytes.len()
                        || !bytes[after_dot].is_ascii_uppercase()
                        || (after_dot + 1 < bytes.len()
                            && bytes[after_dot + 1].is_ascii_uppercase())
                } else {
                    after_pair >= bytes.len() || !bytes[after_pair].is_ascii_alphanumeric()
                };
                if matched {
                    out.push(bytes[idx] as char);
                    out.push(bytes[second_idx] as char);
                    out.push(' ');
                    idx = if has_trailing_dot {
                        after_pair + 1
                    } else {
                        after_pair
                    };
                    continue;
                }
            }
        }
        let ch = input[idx..].chars().next().unwrap();
        out.push(ch);
        idx += ch.len_utf8();
    }
    out
}

fn is_route_sep_byte(b: u8) -> bool {
    b.is_ascii_whitespace() || matches!(b, b'-' | b'_')
}

fn has_route_hash_prefix(text: &str) -> bool {
    let bytes = text.as_bytes();
    for (idx, &b) in bytes.iter().enumerate() {
        if b != b'#' {
            continue;
        }
        let mut end = idx;
        while end > 0 && is_route_sep_byte(bytes[end - 1]) {
            end -= 1;
        }
        if end > 0 && bytes[end - 1] == b'.' {
            end -= 1;
        }
        let mut start = end;
        while start > 0 && bytes[start - 1].is_ascii_alphanumeric() {
            start -= 1;
        }
        if start < end {
            let word = &text[start..end];
            if ROUTE_HASH_PREFIXES.contains(&word) {
                return true;
            }
            if matches!(word, "RD" | "ROAD") {
                let mut prev_end = start;
                while prev_end > 0 && is_route_sep_byte(bytes[prev_end - 1]) {
                    prev_end -= 1;
                }
                if prev_end > 0 && bytes[prev_end - 1] == b'.' {
                    let mut dotted_start = prev_end - 1;
                    while dotted_start > 0 && bytes[dotted_start - 1].is_ascii_alphanumeric() {
                        dotted_start -= 1;
                    }
                    if matches!(&text[dotted_start..prev_end - 1], "CO" | "ST") {
                        return true;
                    }
                }
                if prev_end < start {
                    let mut prev_start = prev_end;
                    while prev_start > 0 && bytes[prev_start - 1].is_ascii_alphanumeric() {
                        prev_start -= 1;
                    }
                    if prev_start < prev_end
                        && matches!(
                            &text[prev_start..prev_end],
                            "COUNTY"
                                | "CO"
                                | "STATE"
                                | "ST"
                                | "MARKET"
                                | "RANCH"
                                | "FM"
                                | "RM"
                                | "RR"
                        )
                    {
                        return true;
                    }
                }
            }
            if word == "MARKET"
                && let Some((prev_start, prev_word)) = prev_ascii_word(text, bytes, start)
            {
                if matches!(prev_word, "FARM" | "RANCH") {
                    return true;
                }
                if prev_word == "TO"
                    && prev_ascii_word(text, bytes, prev_start)
                        .is_some_and(|(_, prior)| matches!(prior, "FARM" | "RANCH"))
                {
                    return true;
                }
            }
            if word == "S"
                && prev_ascii_word(text, bytes, start).is_some_and(|(_, prev)| prev == "U")
            {
                return true;
            }
        }
    }
    false
}

fn prev_ascii_word<'a>(text: &'a str, bytes: &[u8], before: usize) -> Option<(usize, &'a str)> {
    let mut end = before;
    while end > 0 && is_route_sep_byte(bytes[end - 1]) {
        end -= 1;
    }
    if end == before {
        return None;
    }
    let mut start = end;
    while start > 0 && bytes[start - 1].is_ascii_alphanumeric() {
        start -= 1;
    }
    (start < end).then_some((start, &text[start..end]))
}

fn fold_unicode_dash_or_space(ch: char) -> char {
    match ch {
        '\u{2010}'..='\u{2015}' | '\u{2212}' | '\u{fe58}' | '\u{fe63}' | '\u{ff0d}' => '-',
        '\t' | '\n' | '\r' | '\u{000b}' | '\u{000c}' | '\u{00a0}' | '\u{202f}' | '\u{2009}'
        | '\u{200a}' | '\u{2007}' | '\u{2006}' | '\u{2005}' | '\u{2004}' | '\u{2003}'
        | '\u{2002}' | '\u{2001}' | '\u{2000}' | '\u{2008}' | '\u{1680}' | '\u{205f}'
        | '\u{3000}' | '\u{2028}' | '\u{2029}' | '\u{0085}' => ' ',
        _ => ch,
    }
}

fn clean_first_line(line: &str) -> String {
    let upper: String = line
        .chars()
        .filter(|&c| c != '\'' && c != '\u{2019}')
        .map(|c| fold_unicode_dash_or_space(c).to_ascii_uppercase())
        .collect();
    let mut cleaned = collapse_dotted_routes(upper.trim());
    if let Some(pos) = cleaned.find('#')
        && !has_route_hash_prefix(&cleaned)
    {
        cleaned.truncate(pos);
        cleaned = cleaned.trim().to_owned();
    }
    cleaned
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

fn is_single_compound_sep(gap: &str) -> bool {
    let mut seen_sep = false;
    for byte in gap.bytes() {
        if byte.is_ascii_whitespace() {
            continue;
        }
        if matches!(byte, b'/' | b'&' | b'-') && !seen_sep {
            seen_sep = true;
        } else {
            return false;
        }
    }
    seen_sep
}

fn ends_with_route_num_member(tok: &str) -> bool {
    let bytes = tok.as_bytes();
    if bytes.is_empty() {
        return false;
    }
    let last = bytes[bytes.len() - 1];
    if last.is_ascii_digit() {
        return true;
    }
    last.is_ascii_uppercase() && bytes.len() >= 2 && bytes[bytes.len() - 2].is_ascii_digit()
}

fn is_repeat_route_word(tok: &str) -> bool {
    matches!(
        tok,
        "US" | "STATE"
            | "ST"
            | "SR"
            | "SH"
            | "COUNTY"
            | "CO"
            | "CR"
            | "INTERSTATE"
            | "IH"
            | "I"
            | "ROUTE"
            | "RTE"
            | "RT"
            | "HWY"
            | "HIGHWAY"
            | "ROAD"
            | "RD"
            | "FARM"
            | "RANCH"
            | "TO"
            | "MARKET"
            | "FM"
            | "RM"
            | "RR"
    )
}

fn strip_compact_repeat_route_num(tok: &str) -> Option<&str> {
    const COMPACT_PREFIXES: &[&str] = &[
        "HWY", "RTE", "US", "IH", "SR", "SH", "CR", "FM", "RM", "RR", "RT", "I",
    ];
    for &prefix in COMPACT_PREFIXES {
        if let Some(rest) = tok.strip_prefix(prefix)
            && !rest.is_empty()
            && canon_single_route_num(rest).is_some()
        {
            return Some(rest);
        }
    }
    None
}

fn is_pure_ascii_space(s: &str) -> bool {
    !s.is_empty() && s.bytes().all(|b| b.is_ascii_whitespace())
}

fn is_repeat_route_sep(s: &str) -> bool {
    let rest = s.strip_prefix('.').unwrap_or(s);
    if s.starts_with('.') && rest.is_empty() {
        return true;
    }
    if is_pure_ascii_space(rest) {
        return true;
    }
    matches!(
        rest.trim_matches(|ch: char| ch.is_ascii_whitespace()),
        "-" | "#"
    )
}

fn tokenize_street_tail(raw_tail: &str) -> Vec<String> {
    if raw_tail.is_empty() {
        return Vec::new();
    }
    if !raw_tail
        .as_bytes()
        .iter()
        .any(|b| matches!(b, b'/' | b'&' | b'-'))
    {
        return tokenize_alnum_ascii(raw_tail);
    }
    let normalized_storage;
    let raw_tail = if raw_tail.contains('_') {
        normalized_storage = raw_tail.replace('_', " ");
        normalized_storage.as_str()
    } else {
        raw_tail
    };
    let bytes = raw_tail.as_bytes();
    let mut raw_spans: Vec<(usize, usize, String)> = Vec::new();
    let mut idx = 0usize;
    while idx < bytes.len() {
        if !bytes[idx].is_ascii_alphanumeric() {
            idx += 1;
            continue;
        }
        let start = idx;
        while idx < bytes.len() && bytes[idx].is_ascii_alphanumeric() {
            idx += 1;
        }
        raw_spans.push((start, idx, raw_tail[start..idx].to_ascii_uppercase()));
    }
    let mut tokens: Vec<String> = Vec::with_capacity(raw_spans.len());
    let mut i = 0usize;
    while i < raw_spans.len() {
        let (start, _, ref tok) = raw_spans[i];
        if !tokens.is_empty() && i > 0 && ends_with_route_num_member(tokens.last().unwrap()) {
            let gap = &raw_tail[raw_spans[i - 1].1..start];
            if is_single_compound_sep(gap) {
                // Skip up to 4 whitespace/dash-separated repeated route words (e.g. `FARM TO MARKET ROAD`).
                let mut probe = i;
                let mut skipped_units = 0usize;
                while probe < raw_spans.len() && skipped_units < 4 {
                    if probe > i
                        && !is_repeat_route_sep(
                            &raw_tail[raw_spans[probe - 1].1..raw_spans[probe].0],
                        )
                    {
                        break;
                    }
                    let cur = raw_spans[probe].2.as_str();
                    if cur == "U"
                        && probe + 1 < raw_spans.len()
                        && raw_spans[probe + 1].2 == "S"
                        && is_pure_ascii_space(
                            &raw_tail[raw_spans[probe].1..raw_spans[probe + 1].0],
                        )
                    {
                        probe += 2;
                        skipped_units += 1;
                    } else if is_repeat_route_word(cur) {
                        probe += 1;
                        skipped_units += 1;
                    } else {
                        break;
                    }
                }
                let sep_ok = probe == i
                    || (probe < raw_spans.len()
                        && is_repeat_route_sep(
                            &raw_tail[raw_spans[probe - 1].1..raw_spans[probe].0],
                        ));
                let joined_num = if sep_ok && probe < raw_spans.len() {
                    let candidate = raw_spans[probe].2.as_str();
                    if canon_single_route_num(candidate).is_some() {
                        Some(candidate)
                    } else {
                        strip_compact_repeat_route_num(candidate)
                    }
                } else {
                    None
                };
                if let Some(num) = joined_num {
                    let last = tokens.last_mut().unwrap();
                    last.push('_');
                    last.push_str(num);
                    i = probe + 1;
                    continue;
                }
            }
        }
        tokens.push(tok.clone());
        i += 1;
    }
    tokens
}

fn parse_hyphenated_queens(cleaned: &str) -> Option<(String, String, &str)> {
    let bytes = cleaned.as_bytes();
    let mut idx = 0usize;
    while idx < bytes.len() && bytes[idx].is_ascii_digit() {
        idx += 1;
    }
    if idx == 0 {
        return None;
    }
    let d1 = &cleaned[..idx];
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
    let mut house_suffix = String::new();
    if idx < bytes.len() && bytes[idx].is_ascii_uppercase() {
        house_suffix.push(bytes[idx] as char);
        idx += 1;
    }
    if idx < bytes.len() && (bytes[idx].is_ascii_alphanumeric() || bytes[idx] == b'-') {
        return None;
    }
    let house = format!("{}-{}", strip_leading_zeros(d1), strip_leading_zeros(d2));
    Some((house, house_suffix, &cleaned[idx..]))
}

fn parse_hyphenated_letter_house(cleaned: &str) -> Option<(String, String, &str)> {
    let bytes = cleaned.as_bytes();
    let mut idx = 0usize;
    while idx < bytes.len() && bytes[idx].is_ascii_digit() {
        idx += 1;
    }
    if idx == 0 || idx + 1 >= bytes.len() || bytes[idx] != b'-' {
        return None;
    }
    let d1 = &cleaned[..idx];
    let letter_idx = idx + 1;
    if !bytes[letter_idx].is_ascii_uppercase() {
        return None;
    }
    let after = letter_idx + 1;
    if after < bytes.len() && (bytes[after].is_ascii_alphanumeric() || bytes[after] == b'-') {
        return None;
    }
    Some((
        strip_leading_zeros(d1).to_owned(),
        (bytes[letter_idx] as char).to_string(),
        &cleaned[after..],
    ))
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

fn parse_house_and_rest(cleaned: &str) -> Option<(String, String, Vec<String>)> {
    if let Some((house, suffix, tail)) = parse_hyphenated_queens(cleaned) {
        return Some((house, suffix, tokenize_street_tail(tail)));
    }
    if let Some((house, suffix, tail)) = parse_hyphenated_letter_house(cleaned) {
        return Some((house, suffix, tokenize_street_tail(tail)));
    }
    let trimmed = cleaned.trim_start_matches(|ch: char| !ch.is_ascii_alphanumeric());
    let first_end = trimmed
        .find(|ch: char| !ch.is_ascii_alphanumeric())
        .unwrap_or(trimmed.len());
    if first_end == 0 {
        return None;
    }
    let first = &trimmed[..first_end];
    let raw_tail = &trimmed[first_end..];
    if first.bytes().all(|b| b.is_ascii_digit()) {
        return Some((
            strip_leading_zeros(first).to_owned(),
            String::new(),
            tokenize_street_tail(raw_tail),
        ));
    }
    if first.len() >= 2
        && first.as_bytes()[first.len() - 1].is_ascii_uppercase()
        && first.as_bytes()[..first.len() - 1]
            .iter()
            .all(u8::is_ascii_digit)
    {
        let house = strip_leading_zeros(&first[..first.len() - 1]).to_owned();
        let suffix = first[first.len() - 1..].to_owned();
        return Some((house, suffix, tokenize_street_tail(raw_tail)));
    }
    if is_grid_house_number(first) {
        return Some((
            first.to_owned(),
            String::new(),
            tokenize_street_tail(raw_tail),
        ));
    }
    None
}

#[inline]
fn is_prefix_partner(token: &str) -> bool {
    token
        .as_bytes()
        .first()
        .is_some_and(u8::is_ascii_alphabetic)
        && !is_partner_excluded(token)
}

fn combine_intercardinal(first: &str, second: &str) -> Option<&'static str> {
    match (first, second) {
        ("N", "E") => Some("NE"),
        ("N", "W") => Some("NW"),
        ("S", "E") => Some("SE"),
        ("S", "W") => Some("SW"),
        _ => None,
    }
}

fn strip_leading_directionals(tokens: &[String]) -> (&str, &[String]) {
    let mut pre_dir = "";
    let mut idx = 0usize;
    while idx < tokens.len() && DIRECTIONAL_TOKENS.contains(&tokens[idx].as_str()) {
        let nxt = tokens.get(idx + 1).map(String::as_str);
        let nxt2 = tokens.get(idx + 2).map(String::as_str);
        let nxt3 = tokens.get(idx + 3).map(String::as_str);
        let is_st_prefix = nxt == Some("ST") && nxt2.is_some_and(is_prefix_partner);
        let is_st_route = nxt == Some("ST")
            && nxt2.is_some_and(|w| STATE_ROUTE_WORDS.contains(&w))
            && nxt3.and_then(canon_route_num).is_some();
        let is_hwy_route =
            matches!(nxt, Some("HWY" | "HIGHWAY")) && nxt2.and_then(canon_route_num).is_some();
        let is_dir_name = nxt.is_none()
            || (nxt.is_some_and(|w| PURE_ROAD_SUFFIX_TOKENS.contains(&w))
                && !is_st_prefix
                && !is_st_route
                && !is_hwy_route);
        if is_dir_name {
            break;
        }
        let canon = canonical_primary_token(tokens[idx].as_str());
        if idx == 0 {
            pre_dir = canon;
        } else if idx == 1
            && let Some(combined) = combine_intercardinal(pre_dir, canon)
        {
            pre_dir = combined;
        }
        idx += 1;
    }
    (pre_dir, &tokens[idx..])
}

fn match_compact_route(token: &str) -> Option<String> {
    const COMPACT: &[(&str, &str)] = &[
        ("US", "US_"),
        ("IH", "I_"),
        ("SR", "SR_"),
        ("SH", "SR_"),
        ("CR", "CR_"),
        ("FM", "FM_"),
        ("RM", "RM_"),
        ("RR", "RR_"),
        ("HWY", "HWY_"),
        ("RTE", "RT_"),
        ("RT", "RT_"),
        ("I", "I_"),
    ];
    for &(prefix, out_prefix) in COMPACT {
        if let Some(rest) = token.strip_prefix(prefix)
            && !rest.is_empty()
            && let Some(num) = canon_route_num(rest)
        {
            return Some(format!("{out_prefix}{num}"));
        }
    }
    None
}

fn match_numbered_route(tail: &[String]) -> Option<(String, usize)> {
    let t0 = tail.first()?.as_str();
    let t1 = tail.get(1).map(String::as_str).unwrap_or("");
    let t2 = tail.get(2).map(String::as_str).unwrap_or("");
    let t3 = tail.get(3).map(String::as_str).unwrap_or("");
    let t4 = tail.get(4).map(String::as_str).unwrap_or("");
    if t0 == "U" && t1 == "S" {
        if ROUTE_WORDS.contains(&t2)
            && let Some(num) = canon_route_num(t3)
        {
            return Some((format!("US_{num}"), 4));
        }
        if let Some(num) = canon_route_num(t2) {
            return Some((format!("US_{num}"), 3));
        }
    }
    if t0 == "US" {
        if ROUTE_WORDS.contains(&t1)
            && let Some(num) = canon_route_num(t2)
        {
            return Some((format!("US_{num}"), 3));
        }
        if let Some(num) = canon_route_num(t1) {
            return Some((format!("US_{num}"), 2));
        }
    }
    if matches!(t0, "INTERSTATE" | "IH" | "I") {
        if ROUTE_WORDS.contains(&t1)
            && let Some(num) = canon_route_num(t2)
        {
            return Some((format!("I_{num}"), 3));
        }
        if let Some(num) = canon_route_num(t1) {
            return Some((format!("I_{num}"), 2));
        }
    }
    if matches!(t0, "STATE" | "ST")
        && STATE_ROUTE_WORDS.contains(&t1)
        && let Some(num) = canon_route_num(t2)
    {
        return Some((format!("SR_{num}"), 3));
    }
    if matches!(t0, "SR" | "SH")
        && let Some(num) = canon_route_num(t1)
    {
        return Some((format!("SR_{num}"), 2));
    }
    if matches!(t0, "COUNTY" | "CO")
        && COUNTY_ROUTE_WORDS.contains(&t1)
        && let Some(cid) = canon_county_id(t2)
    {
        return Some((format!("CR_{cid}"), 3));
    }
    if t0 == "CR"
        && let Some(cid) = canon_county_id(t1)
    {
        return Some((format!("CR_{cid}"), 2));
    }
    for (word, code) in [("FARM", "FM"), ("RANCH", "RM")] {
        if t0 == word && t1 == "TO" && t2 == "MARKET" {
            if FM_ROUTE_WORDS.contains(&t3)
                && let Some(num) = canon_route_num(t4)
            {
                return Some((format!("{code}_{num}"), 5));
            }
            if let Some(num) = canon_route_num(t3) {
                return Some((format!("{code}_{num}"), 4));
            }
        }
        if t0 == word && t1 == "MARKET" {
            if FM_ROUTE_WORDS.contains(&t2)
                && let Some(num) = canon_route_num(t3)
            {
                return Some((format!("{code}_{num}"), 4));
            }
            if let Some(num) = canon_route_num(t2) {
                return Some((format!("{code}_{num}"), 3));
            }
        }
        if t0 == code {
            if FM_ROUTE_WORDS.contains(&t1)
                && let Some(num) = canon_route_num(t2)
            {
                return Some((format!("{code}_{num}"), 3));
            }
            if let Some(num) = canon_route_num(t1) {
                return Some((format!("{code}_{num}"), 2));
            }
        }
    }
    if t0 == "RANCH"
        && matches!(t1, "ROAD" | "RD")
        && let Some(num) = canon_route_num(t2)
    {
        return Some((format!("RR_{num}"), 3));
    }
    if t0 == "RR" {
        if matches!(t1, "ROAD" | "RD")
            && let Some(num) = canon_route_num(t2)
        {
            return Some((format!("RR_{num}"), 3));
        }
        if let Some(num) = canon_route_num(t1) {
            return Some((format!("RR_{num}"), 2));
        }
    }
    if matches!(t0, "HIGHWAY" | "HWY")
        && let Some(num) = canon_route_num(t1)
    {
        return Some((format!("HWY_{num}"), 2));
    }
    if matches!(t0, "ROUTE" | "RTE" | "RT")
        && let Some(num) = canon_route_num(t1)
    {
        return Some((format!("RT_{num}"), 2));
    }
    match_compact_route(t0).map(|route| (route, 1))
}

fn post_dir_at(tokens: &[String], idx: usize) -> &str {
    let Some(first_raw) = tokens.get(idx).map(String::as_str) else {
        return "";
    };
    if !DIRECTIONAL_TOKENS.contains(&first_raw) {
        return "";
    }
    let first = canonical_primary_token(first_raw);
    if let Some(second_raw) = tokens.get(idx + 1).map(String::as_str)
        && DIRECTIONAL_TOKENS.contains(&second_raw)
    {
        let second = canonical_primary_token(second_raw);
        if let Some(combined) = combine_intercardinal(first, second) {
            return combined;
        }
    }
    first
}

fn extract_street_parts(tail: &[String]) -> Option<(String, String, String, String, bool)> {
    let first = tail.first()?.as_str();
    if NON_STREET_LEAD_TOKENS.contains(&first) {
        return None;
    }
    if let Some((route_tok, consumed)) = match_numbered_route(tail) {
        let post_dir = post_dir_at(tail, consumed);
        return Some((
            route_tok.clone(),
            route_tok,
            String::new(),
            post_dir.to_owned(),
            true,
        ));
    }
    let second = tail.get(1).map(String::as_str);
    let primary = if matches!(first, "SAINT" | "ST" | "MOUNT" | "MT" | "FORT" | "FT")
        && let Some(word) = second
        && is_prefix_partner(word)
    {
        format!("{}_{word}", canonical_primary_token(first))
    } else {
        canonical_primary_token(first).to_owned()
    };

    let span_end = (1..tail.len())
        .find(|&idx| SUITE_STOP_TOKENS.contains(&tail[idx].as_str()))
        .unwrap_or(tail.len());
    let span = &tail[..span_end];
    let last_suffix = (1..span.len())
        .rev()
        .find(|&idx| PURE_ROAD_SUFFIX_TOKENS.contains(&span[idx].as_str()));
    let (core_slice, street_suffix, post_dir) = if let Some(sfx_idx) = last_suffix {
        let post = post_dir_at(span, sfx_idx + 1);
        (
            &span[..sfx_idx],
            canonical_primary_token(span[sfx_idx].as_str()),
            post,
        )
    } else if span.len() >= 3
        && DIRECTIONAL_TOKENS.contains(&span[span.len() - 2].as_str())
        && DIRECTIONAL_TOKENS.contains(&span[span.len() - 1].as_str())
        && let Some(combined) = combine_intercardinal(
            canonical_primary_token(span[span.len() - 2].as_str()),
            canonical_primary_token(span[span.len() - 1].as_str()),
        )
    {
        (&span[..span.len() - 2], "", combined)
    } else if span.len() >= 2 && DIRECTIONAL_TOKENS.contains(&span[span.len() - 1].as_str()) {
        (
            &span[..span.len() - 1],
            "",
            canonical_primary_token(span[span.len() - 1].as_str()),
        )
    } else {
        (span, "", "")
    };
    let street_core = truncate_chars(
        &core_slice
            .iter()
            .map(|tok| canonical_primary_token(tok.as_str()))
            .collect::<Vec<_>>()
            .join("_"),
        96,
    );
    Some((
        primary,
        street_core,
        street_suffix.to_owned(),
        post_dir.to_owned(),
        false,
    ))
}

const ROUTE_CONTINUATION_TOKENS: &[&str] = &[
    "CO",
    "COUNTY",
    "CR",
    "FARM",
    "FM",
    "HIGHWAY",
    "HWY",
    "I",
    "IH",
    "INTERSTATE",
    "MARKET",
    "RANCH",
    "RD",
    "RM",
    "ROAD",
    "ROUTE",
    "RR",
    "RT",
    "RTE",
    "SH",
    "SR",
    "ST",
    "STATE",
    "TO",
    "U",
    "US",
];

fn parse_single_line_building(
    candidate: &str,
    zip_str: &str,
) -> Option<(String, String, bool, bool)> {
    let cleaned = clean_first_line(candidate);
    let (house, house_suffix, rest) = parse_house_and_rest(&cleaned)?;
    let rest_all_dirs = rest.iter().all(|tok| {
        DIRECTIONAL_TOKENS.contains(&tok.as_str())
            || ROUTE_CONTINUATION_TOKENS.contains(&tok.as_str())
    });
    let (pre_dir, tail) = strip_leading_directionals(&rest);
    let Some((primary, street_core, street_suffix, post_dir, is_route)) =
        extract_street_parts(tail)
    else {
        return rest_all_dirs.then(|| (String::new(), String::new(), false, true));
    };
    let can_continue = rest_all_dirs
        || (is_route
            && (cleaned.ends_with('/')
                || cleaned.ends_with('&')
                || rest
                    .last()
                    .is_some_and(|tok| ROUTE_CONTINUATION_TOKENS.contains(&tok.as_str()))));
    let bldg_key = truncate_chars(&format!("{house}|{primary}|{zip_str}"), 128);
    let core_bounded = truncate_chars(&street_core, 96);
    let (norm_pre, norm_post) = if pre_dir.is_empty() && !post_dir.is_empty() {
        (post_dir.as_str(), "")
    } else if !pre_dir.is_empty() && post_dir == pre_dir {
        (pre_dir, "")
    } else {
        (pre_dir, post_dir.as_str())
    };
    let compat_sig =
        format!("{house_suffix}|{norm_pre}|{norm_post}|{core_bounded}|{street_suffix}");
    Some((bldg_key, compat_sig, is_route, can_continue))
}

/// Normalize a street line (with optional `second_line` route continuation or fallback)
/// and ZIP into `(building_key, compat_sig)` matching Python and SQL.
pub fn normalize_building_key_and_compat_with_line2(
    first_line: Option<&str>,
    second_line: Option<&str>,
    postal_code: Option<&str>,
    fallback_key: Option<&str>,
) -> (Option<String>, String) {
    if let Some(zip5) = extract_zip5(postal_code) {
        let zip_str = std::str::from_utf8(&zip5).unwrap_or("");
        let l1_parsed = first_line
            .filter(|s| !s.is_empty())
            .and_then(|s| parse_single_line_building(s, zip_str));
        if let Some((_, _, is_route, can_continue)) = l1_parsed.as_ref()
            && let Some(l2) = second_line.filter(|s| !s.trim().is_empty())
            && (*can_continue || (*is_route && l2.trim_start().starts_with(['/', '&'])))
            && let Some(l1) = first_line
        {
            let combined_input = format!("{l1} {l2}");
            if let Some((bldg_key, compat_sig, true, _)) =
                parse_single_line_building(&combined_input, zip_str)
                && !bldg_key.is_empty()
            {
                return (Some(bldg_key), compat_sig);
            }
        }
        if let Some((bldg_key, compat_sig, _, _)) = l1_parsed
            && !bldg_key.is_empty()
        {
            return (Some(bldg_key), compat_sig);
        }
        if let Some(l2) = second_line.filter(|s| !s.is_empty())
            && let Some((bldg_key, compat_sig, _, _)) = parse_single_line_building(l2, zip_str)
            && !bldg_key.is_empty()
        {
            return (Some(bldg_key), compat_sig);
        }
    }

    let fb = fallback_key.unwrap_or("").trim();
    if !fb.is_empty() {
        let out = truncate_chars(&format!("uuid:{}", fb.to_ascii_lowercase()), 128);
        return (Some(out), String::new());
    }
    (None, String::new())
}

/// Normalize a street line and ZIP into `(building_key, compat_sig)` matching Python and SQL.
pub fn normalize_building_key_and_compat(
    first_line: Option<&str>,
    postal_code: Option<&str>,
    fallback_key: Option<&str>,
) -> (Option<String>, String) {
    normalize_building_key_and_compat_with_line2(first_line, None, postal_code, fallback_key)
}

/// Consolidate inline suites, apostrophes, routes, and street variants onto one V4 key.
pub fn normalize_building_key(
    first_line: Option<&str>,
    postal_code: Option<&str>,
    fallback_key: Option<&str>,
) -> Option<String> {
    normalize_building_key_and_compat(first_line, postal_code, fallback_key).0
}

/// Rewrite the leading aliased street-core token when clinician-scoped office aliasing fires.
pub fn alias_normalize_compat_sig(
    compat_sig: &str,
    legacy_key: &str,
    canonical_key: &str,
) -> String {
    if compat_sig.is_empty() || canonical_key.is_empty() || canonical_key == legacy_key {
        return compat_sig.to_owned();
    }
    let Some(leg_primary) = legacy_key.split('|').nth(1).filter(|s| !s.is_empty()) else {
        return compat_sig.to_owned();
    };
    let Some(can_primary) = canonical_key.split('|').nth(1).filter(|s| !s.is_empty()) else {
        return compat_sig.to_owned();
    };
    let mut parts = compat_sig.split('|');
    let (Some(hs), Some(pre), Some(post), Some(core), Some(sfx), None) = (
        parts.next(),
        parts.next(),
        parts.next(),
        parts.next(),
        parts.next(),
        parts.next(),
    ) else {
        return compat_sig.to_owned();
    };
    let rewritten_core = if core == leg_primary {
        truncate_chars(can_primary, 96)
    } else if let Some(rest) = core.strip_prefix(leg_primary)
        && rest.starts_with('_')
    {
        truncate_chars(&format!("{can_primary}{rest}"), 96)
    } else {
        return compat_sig.to_owned();
    };
    format!("{hs}|{pre}|{post}|{rewritten_core}|{sfx}")
}
