use super::decode::SliceCursor;
use super::{invalid, HospitalPriceBlockResult, HOSPITAL_PRICE_FACT_BLOCK_MAX_ROWS};
use std::collections::HashSet;

pub(super) type PayerPlanRef<'a> = (&'a str, Option<&'a str>, Option<&'a str>);

pub(super) fn decode_payer_plan_dictionary(
    lane: &[u8],
    include_rate_term: bool,
    allow_missing_plan: bool,
) -> HospitalPriceBlockResult<Vec<PayerPlanRef<'_>>> {
    let mut cursor = SliceCursor::new(lane);
    let count = cursor.u16()? as usize;
    if count > HOSPITAL_PRICE_FACT_BLOCK_MAX_ROWS {
        return Err(invalid("payer-plan dictionary has too many entries"));
    }
    let mut entries = Vec::with_capacity(count);
    let mut unique = HashSet::with_capacity(count);
    for _ in 0..count {
        let value = (
            cursor.text()?,
            if allow_missing_plan {
                cursor.optional_text()?
            } else {
                Some(cursor.text()?)
            },
            if include_rate_term {
                cursor.optional_text()?
            } else {
                None
            },
        );
        if !unique.insert(value) {
            return Err(invalid("payer-plan dictionary contains a duplicate entry"));
        }
        entries.push(value);
    }
    cursor.finish()?;
    Ok(entries)
}
