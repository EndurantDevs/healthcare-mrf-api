// Licensed under the HealthPorta Non-Commercial License (see LICENSE).
//! Zero-allocation U.S. jurisdiction state canonicalization and primary taxonomy switch parsing.

use super::dict::pg_btrim_spaces;

const MAX_US_STATE_NAME_LEN: usize = 44;

/// Match PostgreSQL `(upper(btrim(COALESCE(switch, ''))) = 'Y')`.
#[inline]
pub(crate) fn parse_primary_taxonomy_switch(raw: &[u8]) -> bool {
    matches!(pg_btrim_spaces(raw), b"Y" | b"y")
}

/// Match `canonical_us_state_code_sql` for U.S. states, DC, and inhabited territories.
#[inline]
pub(crate) fn canonical_us_state_code(raw: &[u8]) -> Option<&'static [u8]> {
    let trimmed = pg_btrim_spaces(raw);
    let len = trimmed.len();
    if len == 2 {
        let code = [
            trimmed[0].to_ascii_uppercase(),
            trimmed[1].to_ascii_uppercase(),
        ];
        return canonical_two_letter_code(&code);
    }
    if !(4..=MAX_US_STATE_NAME_LEN).contains(&len) {
        return None;
    }
    let mut upper = [0u8; MAX_US_STATE_NAME_LEN];
    for (dst, &src) in upper.iter_mut().zip(trimmed.iter()) {
        if !src.is_ascii() {
            return None;
        }
        *dst = src.to_ascii_uppercase();
    }
    canonical_state_name(&upper[..len])
}

#[inline]
fn canonical_two_letter_code(code: &[u8; 2]) -> Option<&'static [u8]> {
    match code {
        b"AK" => Some(b"AK"),
        b"AL" => Some(b"AL"),
        b"AR" => Some(b"AR"),
        b"AS" => Some(b"AS"),
        b"AZ" => Some(b"AZ"),
        b"CA" => Some(b"CA"),
        b"CO" => Some(b"CO"),
        b"CT" => Some(b"CT"),
        b"DC" => Some(b"DC"),
        b"DE" => Some(b"DE"),
        b"FL" => Some(b"FL"),
        b"GA" => Some(b"GA"),
        b"GU" => Some(b"GU"),
        b"HI" => Some(b"HI"),
        b"IA" => Some(b"IA"),
        b"ID" => Some(b"ID"),
        b"IL" => Some(b"IL"),
        b"IN" => Some(b"IN"),
        b"KS" => Some(b"KS"),
        b"KY" => Some(b"KY"),
        b"LA" => Some(b"LA"),
        b"MA" => Some(b"MA"),
        b"MD" => Some(b"MD"),
        b"ME" => Some(b"ME"),
        b"MI" => Some(b"MI"),
        b"MN" => Some(b"MN"),
        b"MO" => Some(b"MO"),
        b"MP" => Some(b"MP"),
        b"MS" => Some(b"MS"),
        b"MT" => Some(b"MT"),
        b"NC" => Some(b"NC"),
        b"ND" => Some(b"ND"),
        b"NE" => Some(b"NE"),
        b"NH" => Some(b"NH"),
        b"NJ" => Some(b"NJ"),
        b"NM" => Some(b"NM"),
        b"NV" => Some(b"NV"),
        b"NY" => Some(b"NY"),
        b"OH" => Some(b"OH"),
        b"OK" => Some(b"OK"),
        b"OR" => Some(b"OR"),
        b"PA" => Some(b"PA"),
        b"PR" => Some(b"PR"),
        b"RI" => Some(b"RI"),
        b"SC" => Some(b"SC"),
        b"SD" => Some(b"SD"),
        b"TN" => Some(b"TN"),
        b"TX" => Some(b"TX"),
        b"UT" => Some(b"UT"),
        b"VA" => Some(b"VA"),
        b"VI" => Some(b"VI"),
        b"VT" => Some(b"VT"),
        b"WA" => Some(b"WA"),
        b"WI" => Some(b"WI"),
        b"WV" => Some(b"WV"),
        b"WY" => Some(b"WY"),
        _ => None,
    }
}

fn canonical_state_name(upper: &[u8]) -> Option<&'static [u8]> {
    match upper {
        b"ALABAMA" => Some(b"AL"),
        b"ALASKA" => Some(b"AK"),
        b"AMERICAN SAMOA" => Some(b"AS"),
        b"ARIZONA" => Some(b"AZ"),
        b"ARKANSAS" => Some(b"AR"),
        b"CALIFORNIA" => Some(b"CA"),
        b"COLORADO" => Some(b"CO"),
        b"COMMONWEALTH OF THE NORTHERN MARIANA ISLANDS" => Some(b"MP"),
        b"CONNECTICUT" => Some(b"CT"),
        b"DELAWARE" => Some(b"DE"),
        b"DISTRICT OF COLUMBIA" => Some(b"DC"),
        b"FLORIDA" => Some(b"FL"),
        b"GEORGIA" => Some(b"GA"),
        b"GUAM" => Some(b"GU"),
        b"HAWAII" => Some(b"HI"),
        b"IDAHO" => Some(b"ID"),
        b"ILLINOIS" => Some(b"IL"),
        b"INDIANA" => Some(b"IN"),
        b"IOWA" => Some(b"IA"),
        b"KANSAS" => Some(b"KS"),
        b"KENTUCKY" => Some(b"KY"),
        b"LOUISIANA" => Some(b"LA"),
        b"MAINE" => Some(b"ME"),
        b"MARYLAND" => Some(b"MD"),
        b"MASSACHUSETTS" => Some(b"MA"),
        b"MICHIGAN" => Some(b"MI"),
        b"MINNESOTA" => Some(b"MN"),
        b"MISSISSIPPI" => Some(b"MS"),
        b"MISSOURI" => Some(b"MO"),
        b"MONTANA" => Some(b"MT"),
        b"NEBRASKA" => Some(b"NE"),
        b"NEVADA" => Some(b"NV"),
        b"NEW HAMPSHIRE" => Some(b"NH"),
        b"NEW JERSEY" => Some(b"NJ"),
        b"NEW MEXICO" => Some(b"NM"),
        b"NEW YORK" => Some(b"NY"),
        b"NORTH CAROLINA" => Some(b"NC"),
        b"NORTH DAKOTA" => Some(b"ND"),
        b"NORTHERN MARIANA ISLANDS" => Some(b"MP"),
        b"OHIO" => Some(b"OH"),
        b"OKLAHOMA" => Some(b"OK"),
        b"OREGON" => Some(b"OR"),
        b"PENNSYLVANIA" => Some(b"PA"),
        b"PUERTO RICO" => Some(b"PR"),
        b"RHODE ISLAND" => Some(b"RI"),
        b"SOUTH CAROLINA" => Some(b"SC"),
        b"SOUTH DAKOTA" => Some(b"SD"),
        b"TENNESSEE" => Some(b"TN"),
        b"TEXAS" => Some(b"TX"),
        b"U.S. VIRGIN ISLANDS" => Some(b"VI"),
        b"US VIRGIN ISLANDS" => Some(b"VI"),
        b"UTAH" => Some(b"UT"),
        b"VERMONT" => Some(b"VT"),
        b"VIRGIN ISLANDS" => Some(b"VI"),
        b"VIRGINIA" => Some(b"VA"),
        b"WASHINGTON" => Some(b"WA"),
        b"WEST VIRGINIA" => Some(b"WV"),
        b"WISCONSIN" => Some(b"WI"),
        b"WYOMING" => Some(b"WY"),
        _ => None,
    }
}
