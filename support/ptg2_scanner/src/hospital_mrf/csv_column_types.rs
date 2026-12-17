#[derive(Clone, Copy, Debug)]
struct CodeColumns {
    code: usize,
    code_type: usize,
}

#[derive(Clone, Debug)]
struct CommonCsvColumns {
    description: usize,
    codes: Vec<CodeColumns>,
    modifiers: usize,
    setting: usize,
    billing_class: Option<usize>,
    drug_unit: Option<usize>,
    drug_type: Option<usize>,
    gross_charge: usize,
    discounted_cash: usize,
    minimum: usize,
    maximum: usize,
    additional_generic_notes: usize,
}

#[derive(Clone, Debug)]
struct TallCsvColumns {
    profile: CmsProfile,
    requires_estimated_amount: bool,
    common: CommonCsvColumns,
    payer_name: usize,
    plan_name: usize,
    standard_charge_dollar: usize,
    standard_charge_percentage: usize,
    standard_charge_algorithm: usize,
    estimated_amount: Option<usize>,
    median_amount: Option<usize>,
    percentile_10: Option<usize>,
    percentile_90: Option<usize>,
    allowed_count: Option<usize>,
    methodology: usize,
    additional_payer_notes: Option<usize>,
}

#[derive(Clone, Debug)]
struct WidePayerColumns {
    payer_name: String,
    plan_name: String,
    negotiated_rate_term: Option<String>,
    standard_charge_dollar: Option<usize>,
    standard_charge_percentage: Option<usize>,
    standard_charge_algorithm: Option<usize>,
    estimated_amount: Option<usize>,
    median_amount: Option<usize>,
    percentile_10: Option<usize>,
    percentile_90: Option<usize>,
    allowed_count: Option<usize>,
    methodology: Option<usize>,
    additional_payer_notes: Option<usize>,
}

#[derive(Clone, Debug)]
struct WideCsvColumns {
    profile: CmsProfile,
    requires_estimated_amount: bool,
    common: CommonCsvColumns,
    payers: Vec<WidePayerColumns>,
    duplicate_columns: Vec<(usize, usize)>,
    orphan_empty_columns: Vec<usize>,
}

#[derive(Default)]
struct WidePayerBuilder {
    payer_name: String,
    plan_name: String,
    negotiated_rate_term: Option<String>,
    standard_charge_dollar: Option<usize>,
    standard_charge_percentage: Option<usize>,
    standard_charge_algorithm: Option<usize>,
    estimated_amount: Option<usize>,
    median_amount: Option<usize>,
    percentile_10: Option<usize>,
    percentile_90: Option<usize>,
    allowed_count: Option<usize>,
    methodology: Option<usize>,
    additional_payer_notes: Option<usize>,
}

fn is_wide_payer_placeholder(value: &str) -> bool {
    value.eq_ignore_ascii_case("[payer_name]")
        || value.eq_ignore_ascii_case("[plan_name]")
}

fn reject_used_wide_payer_placeholder(
    record: &StringRecord,
    payer: &WidePayerColumns,
) -> io::Result<()> {
    if !is_wide_payer_placeholder(&payer.payer_name)
        && !is_wide_payer_placeholder(&payer.plan_name)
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
