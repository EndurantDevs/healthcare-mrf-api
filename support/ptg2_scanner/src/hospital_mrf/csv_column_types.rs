use super::*;

#[derive(Clone, Copy, Debug)]
pub(super) struct CodeColumns {
    pub(super) code: usize,
    pub(super) code_type: usize,
}

#[derive(Clone, Debug)]
pub(super) struct CommonCsvColumns {
    pub(super) description: usize,
    pub(super) codes: Vec<CodeColumns>,
    pub(super) modifiers: usize,
    pub(super) setting: usize,
    pub(super) billing_class: Option<usize>,
    pub(super) drug_unit: Option<usize>,
    pub(super) drug_type: Option<usize>,
    pub(super) gross_charge: usize,
    pub(super) discounted_cash: usize,
    pub(super) minimum: usize,
    pub(super) maximum: usize,
    pub(super) additional_generic_notes: usize,
}

#[derive(Clone, Debug)]
pub(super) struct TallCsvColumns {
    pub(super) profile: CmsProfile,
    pub(super) requires_estimated_amount: bool,
    pub(super) common: CommonCsvColumns,
    pub(super) payer_name: usize,
    pub(super) plan_name: usize,
    pub(super) standard_charge_dollar: usize,
    pub(super) standard_charge_percentage: usize,
    pub(super) standard_charge_algorithm: usize,
    pub(super) estimated_amount: Option<usize>,
    pub(super) median_amount: Option<usize>,
    pub(super) percentile_10: Option<usize>,
    pub(super) percentile_90: Option<usize>,
    pub(super) allowed_count: Option<usize>,
    pub(super) methodology: usize,
    pub(super) additional_payer_notes: Option<usize>,
}

#[derive(Clone, Debug)]
pub(super) struct WidePayerColumns {
    pub(super) payer_name: String,
    pub(super) plan_name: String,
    pub(super) negotiated_rate_term: Option<String>,
    pub(super) standard_charge_dollar: Option<usize>,
    pub(super) standard_charge_percentage: Option<usize>,
    pub(super) standard_charge_algorithm: Option<usize>,
    pub(super) estimated_amount: Option<usize>,
    pub(super) median_amount: Option<usize>,
    pub(super) percentile_10: Option<usize>,
    pub(super) percentile_90: Option<usize>,
    pub(super) allowed_count: Option<usize>,
    pub(super) methodology: Option<usize>,
    pub(super) additional_payer_notes: Option<usize>,
}

#[derive(Clone, Debug)]
pub(super) struct WideCsvColumns {
    pub(super) profile: CmsProfile,
    pub(super) requires_estimated_amount: bool,
    pub(super) common: CommonCsvColumns,
    pub(super) payers: Vec<WidePayerColumns>,
    pub(super) duplicate_columns: Vec<(usize, usize)>,
    pub(super) orphan_empty_columns: Vec<usize>,
}

#[derive(Default)]
pub(super) struct WidePayerBuilder {
    pub(super) payer_name: String,
    pub(super) plan_name: String,
    pub(super) negotiated_rate_term: Option<String>,
    pub(super) standard_charge_dollar: Option<usize>,
    pub(super) standard_charge_percentage: Option<usize>,
    pub(super) standard_charge_algorithm: Option<usize>,
    pub(super) estimated_amount: Option<usize>,
    pub(super) median_amount: Option<usize>,
    pub(super) percentile_10: Option<usize>,
    pub(super) percentile_90: Option<usize>,
    pub(super) allowed_count: Option<usize>,
    pub(super) methodology: Option<usize>,
    pub(super) additional_payer_notes: Option<usize>,
}

fn is_wide_payer_placeholder(value: &str) -> bool {
    value.eq_ignore_ascii_case("[payer_name]") || value.eq_ignore_ascii_case("[plan_name]")
}

pub(super) fn reject_used_wide_payer_placeholder(
    record: &StringRecord,
    payer: &WidePayerColumns,
) -> io::Result<()> {
    if !is_wide_payer_placeholder(&payer.payer_name) && !is_wide_payer_placeholder(&payer.plan_name)
    {
        return Ok(());
    }
    let evidence_columns = [
        payer.standard_charge_dollar,
        payer.standard_charge_percentage,
        payer.standard_charge_algorithm,
        payer.estimated_amount,
        payer.median_amount,
        payer.percentile_10,
        payer.percentile_90,
        payer.allowed_count,
        payer.methodology,
        payer.additional_payer_notes,
    ];
    if evidence_columns
        .iter()
        .any(|column| !csv_profile_value(record, *column).is_empty())
    {
        return Err(invalid(
            "wide CSV payer headers must replace payer and plan placeholders",
        ));
    }
    Ok(())
}
