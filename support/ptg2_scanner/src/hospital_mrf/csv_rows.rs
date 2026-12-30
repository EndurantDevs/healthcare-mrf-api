use super::*;

pub(super) fn csv_value(record: &StringRecord, column: usize) -> &str {
    record.get(column).unwrap_or("").trim()
}

pub(super) fn csv_profile_value(record: &StringRecord, column: Option<usize>) -> &str {
    column.map_or("", |column| csv_value(record, column))
}

pub(super) fn parse_csv_service(
    record: &StringRecord,
    columns: &CommonCsvColumns,
    profile: CmsProfile,
) -> io::Result<ServiceRow> {
    let mut codes = Vec::new();
    for code_columns in &columns.codes {
        let code = csv_value(record, code_columns.code);
        let code_type = csv_value(record, code_columns.code_type);
        if code.is_empty() && code_type.is_empty() {
            continue;
        }
        if code.is_empty() || code_type.is_empty() {
            return Err(invalid("CSV code and code type must be supplied together"));
        }
        codes.push(CodeRow {
            code_type: code_type.to_owned(),
            code: code.to_owned(),
        });
    }
    let drug_unit = optional_decimal(csv_profile_value(record, columns.drug_unit), "drug unit")?;
    let drug_type = optional_text(csv_profile_value(record, columns.drug_type));
    let raw_description = record.get(columns.description).unwrap_or("");
    let description = if raw_description.contains('\0') {
        let stripped = raw_description.replace('\0', "");
        if stripped.trim().is_empty() {
            raw_description.to_owned()
        } else {
            stripped
        }
    } else {
        raw_description.to_owned()
    };
    let service = validate_service(
        ServiceRow {
            description,
            codes,
            drug_unit,
            drug_type,
        },
        true,
    )?;
    if profile == CmsProfile::V2
        && service
            .codes
            .iter()
            .any(|code| is_v3_only_code_type(&code.code_type))
    {
        return Err(invalid("CMS CSV V2 uses a V3-only code type"));
    }
    Ok(service)
}

pub(super) fn parse_csv_charge(
    record: &StringRecord,
    columns: &CommonCsvColumns,
    max_fanout_rows: usize,
) -> io::Result<ChargeRow> {
    Ok(ChargeRow {
        setting: csv_value(record, columns.setting).to_owned(),
        billing_class: columns
            .billing_class
            .and_then(|column| optional_text(csv_value(record, column))),
        modifier_codes: split_pipe_bounded(
            csv_value(record, columns.modifiers),
            "modifier code",
            max_fanout_rows,
        )?,
        gross_charge: optional_decimal(csv_value(record, columns.gross_charge), "gross_charge")?,
        discounted_cash: optional_decimal(
            csv_value(record, columns.discounted_cash),
            "discounted_cash",
        )?,
        minimum: optional_decimal(csv_value(record, columns.minimum), "minimum")?,
        maximum: optional_decimal(csv_value(record, columns.maximum), "maximum")?,
        additional_generic_notes: optional_text(csv_value(
            record,
            columns.additional_generic_notes,
        )),
    })
}

pub(super) fn csv_row_has_code(record: &StringRecord, columns: &CommonCsvColumns) -> bool {
    columns.codes.iter().any(|columns| {
        !csv_value(record, columns.code).is_empty()
            || !csv_value(record, columns.code_type).is_empty()
    })
}

pub(super) fn parse_csv_modifier(
    record: &StringRecord,
    columns: &CommonCsvColumns,
) -> io::Result<ModifierRow> {
    let setting = optional_text(csv_value(record, columns.setting))
        .as_deref()
        .map(|value| canonical_setting(value, true))
        .transpose()?;
    Ok(ModifierRow {
        code: required_text(csv_value(record, columns.modifiers), "modifier code")?.to_owned(),
        description: required_text(
            csv_value(record, columns.description),
            "modifier description",
        )?
        .to_owned(),
        setting,
        additional_generic_notes: optional_text(csv_value(
            record,
            columns.additional_generic_notes,
        )),
    })
}

enum TallModifierPayerOutcome {
    Absent,
    EmptyNamedPayer,
    Present(ModifierPayerRow),
}

fn parse_tall_modifier_payer(
    record: &StringRecord,
    columns: &TallCsvColumns,
) -> io::Result<TallModifierPayerOutcome> {
    let payer_name = optional_text(csv_value(record, columns.payer_name));
    let plan_name = optional_text(csv_value(record, columns.plan_name));
    let standard_charge_dollar = optional_decimal(
        csv_value(record, columns.standard_charge_dollar),
        "standard_charge_dollar",
    )?;
    let standard_charge_percentage = optional_decimal(
        csv_value(record, columns.standard_charge_percentage),
        "standard_charge_percentage",
    )?;
    let standard_charge_algorithm =
        optional_text(csv_value(record, columns.standard_charge_algorithm));
    let description = optional_text(csv_value(
        record,
        columns
            .additional_payer_notes
            .unwrap_or(columns.common.additional_generic_notes),
    ));
    if payer_name.is_none()
        && plan_name.is_none()
        && standard_charge_dollar.is_none()
        && standard_charge_percentage.is_none()
        && standard_charge_algorithm.is_none()
        && description.is_none()
    {
        return Ok(TallModifierPayerOutcome::Absent);
    }
    if payer_name.is_some() != plan_name.is_some() {
        return Err(invalid(if payer_name.is_some() {
            "modifier payer evidence requires plan_name"
        } else {
            "modifier payer evidence requires payer_name"
        }));
    }
    if standard_charge_dollar.is_none()
        && standard_charge_percentage.is_none()
        && standard_charge_algorithm.is_none()
        && description.is_none()
    {
        if payer_name.is_some() && plan_name.is_some() {
            return Ok(TallModifierPayerOutcome::EmptyNamedPayer);
        }
        return Err(invalid(
            "modifier payer requires a charge adjustment or explanatory note",
        ));
    }
    Ok(TallModifierPayerOutcome::Present(ModifierPayerRow {
        payer_name,
        plan_name,
        negotiated_rate_term: None,
        description,
        standard_charge_dollar,
        standard_charge_percentage,
        standard_charge_algorithm,
    }))
}

pub(super) fn parse_wide_modifier_payers(
    record: &StringRecord,
    columns: &[WidePayerColumns],
) -> io::Result<Vec<ModifierPayerRow>> {
    let mut payers = Vec::new();
    for payer in columns {
        reject_used_wide_payer_placeholder(record, payer)?;
        let adjustment_columns = [
            payer.standard_charge_dollar,
            payer.standard_charge_percentage,
            payer.standard_charge_algorithm,
        ];
        let description = csv_profile_value(record, payer.additional_payer_notes);
        if adjustment_columns
            .iter()
            .all(|column| csv_profile_value(record, *column).is_empty())
            && description.is_empty()
        {
            continue;
        }
        let payer_name = required_text(&payer.payer_name, "modifier payer_name")?.to_owned();
        let plan_name = required_text(&payer.plan_name, "modifier plan_name")?.to_owned();
        payers.push(ModifierPayerRow {
            payer_name: Some(payer_name),
            plan_name: Some(plan_name),
            negotiated_rate_term: payer.negotiated_rate_term.clone(),
            description: optional_text(description),
            standard_charge_dollar: optional_decimal(
                csv_profile_value(record, payer.standard_charge_dollar),
                "standard_charge_dollar",
            )?,
            standard_charge_percentage: optional_decimal(
                csv_profile_value(record, payer.standard_charge_percentage),
                "standard_charge_percentage",
            )?,
            standard_charge_algorithm: optional_text(csv_profile_value(
                record,
                payer.standard_charge_algorithm,
            )),
        });
    }
    Ok(payers)
}

fn parse_tall_payer(
    record: &StringRecord,
    columns: &TallCsvColumns,
    generic_notes: Option<&str>,
) -> io::Result<Option<PayerChargeRow>> {
    if columns.profile == CmsProfile::V3
        && !csv_profile_value(record, columns.estimated_amount).is_empty()
    {
        return Err(invalid("estimated_amount is not valid for CMS V3"));
    }
    let explicit_payer_notes = csv_profile_value(record, columns.additional_payer_notes);
    if explicit_payer_notes.contains('\0') {
        return Err(invalid("hospital MRF payer_charge COPY row contains NUL"));
    }
    let reject_unbound_explicit_note = || {
        if explicit_payer_notes.is_empty() {
            Ok(())
        } else {
            Err(invalid(
                "explicit additional_payer_notes requires a material payer charge",
            ))
        }
    };
    let payer_columns = [
        Some(columns.payer_name),
        Some(columns.plan_name),
        Some(columns.standard_charge_dollar),
        Some(columns.standard_charge_percentage),
        Some(columns.standard_charge_algorithm),
        columns.estimated_amount,
        columns.median_amount,
        columns.percentile_10,
        columns.percentile_90,
        columns.allowed_count,
    ];
    if columns.profile == CmsProfile::V3
        && csv_value(record, columns.payer_name).is_empty()
        && csv_value(record, columns.plan_name) == "#N/A"
        && payer_columns[2..]
            .iter()
            .all(|column| csv_profile_value(record, *column).is_empty())
        && csv_value(record, columns.methodology).is_empty()
        && explicit_payer_notes.is_empty()
    {
        return Ok(None);
    }
    if columns.profile == CmsProfile::V3
        && csv_value(record, columns.payer_name) == "All Payers / All Plans"
        && csv_value(record, columns.plan_name).is_empty()
        && csv_value(record, columns.methodology).is_empty()
        && payer_columns[2..]
            .iter()
            .all(|column| csv_profile_value(record, *column).is_empty())
    {
        // A generic service-price label is not a payer; the charge must still validate.
        reject_unbound_explicit_note()?;
        return Ok(None);
    }
    if payer_columns
        .iter()
        .all(|column| csv_profile_value(record, *column).is_empty())
    {
        reject_unbound_explicit_note()?;
        let methodology = csv_value(record, columns.methodology).trim();
        if !(methodology.is_empty()
            || columns.profile == CmsProfile::V2
                && methodology.eq_ignore_ascii_case("gross charge"))
        {
            canonical_methodology(methodology, true)?;
        }
        return Ok(None);
    }
    if [
        Some(columns.payer_name),
        Some(columns.plan_name),
        Some(columns.standard_charge_dollar),
        Some(columns.standard_charge_percentage),
        Some(columns.standard_charge_algorithm),
        columns.estimated_amount,
        columns.median_amount,
        columns.percentile_10,
        columns.percentile_90,
    ]
    .iter()
    .all(|column| csv_profile_value(record, *column).trim().is_empty())
        && csv_profile_value(record, columns.allowed_count).trim() == "0"
        && generic_notes.is_some_and(|notes| !notes.trim().is_empty())
    {
        reject_unbound_explicit_note()?;
        let methodology = csv_value(record, columns.methodology).trim();
        if !methodology.is_empty() {
            canonical_methodology(methodology, true)?;
        }
        return Ok(None);
    }
    let payer = PayerChargeRow {
        payer_name: csv_value(record, columns.payer_name).to_owned(),
        plan_name: Some(csv_value(record, columns.plan_name).to_owned()),
        negotiated_rate_term: None,
        standard_charge_dollar: optional_decimal(
            csv_value(record, columns.standard_charge_dollar),
            "standard_charge_dollar",
        )?,
        standard_charge_percentage: optional_decimal(
            csv_value(record, columns.standard_charge_percentage),
            "standard_charge_percentage",
        )?,
        standard_charge_algorithm: optional_text(csv_value(
            record,
            columns.standard_charge_algorithm,
        )),
        estimated_amount: optional_decimal(
            csv_profile_value(record, columns.estimated_amount),
            "estimated_amount",
        )?,
        median_amount: optional_decimal(
            csv_profile_value(record, columns.median_amount),
            "median_amount",
        )?,
        percentile_10: optional_decimal(
            csv_profile_value(record, columns.percentile_10),
            "10th_percentile",
        )?,
        percentile_90: optional_decimal(
            csv_profile_value(record, columns.percentile_90),
            "90th_percentile",
        )?,
        allowed_count: optional_text(csv_profile_value(record, columns.allowed_count))
            .as_deref()
            .map(|value| allowed_count(value, true))
            .transpose()?,
        methodology: csv_value(record, columns.methodology).to_owned(),
        additional_payer_notes: match columns.additional_payer_notes {
            Some(_) => optional_text(explicit_payer_notes),
            None => generic_notes.and_then(optional_text),
        },
    };
    if columns.profile == CmsProfile::V3 && is_explicitly_uncontracted_csv_payer(&payer) {
        return Ok(None);
    }
    let charge_free_v3_statistics = columns.profile == CmsProfile::V3
        && payer.plan_name.as_deref() == Some("")
        && !payer
            .payer_name
            .eq_ignore_ascii_case("All Payers / All Plans")
        && (payer.median_amount.is_some()
            || payer.percentile_10.is_some()
            || payer.percentile_90.is_some()
            || payer.allowed_count.is_some());
    if !payer_has_charge(&payer) {
        if columns.profile == CmsProfile::V2 {
            validate_charge_free_csv_payer(&payer, generic_notes)?;
            return Ok(None);
        }
        if charge_free_v3_statistics
            && validate_charge_free_csv_payer(&payer, generic_notes).is_ok()
        {
            return Ok(None);
        }
    }
    // Tall generic notes can explain payer charges even with an extra payer-notes column.
    let payer = validate_csv_payer(
        payer,
        generic_notes,
        true,
        columns.profile,
        columns.requires_estimated_amount,
    )?;
    Ok(payer_has_charge(&payer).then_some(payer))
}

pub(super) fn parse_wide_payers(
    record: &StringRecord,
    columns: &[WidePayerColumns],
    profile: CmsProfile,
    requires_estimated_amount: bool,
) -> io::Result<Vec<PayerChargeRow>> {
    let mut payers = Vec::new();
    for payer in columns {
        reject_used_wide_payer_placeholder(record, payer)?;
        let relevant_columns = [
            payer.standard_charge_dollar,
            payer.standard_charge_percentage,
            payer.standard_charge_algorithm,
            payer.estimated_amount,
            payer.median_amount,
            payer.percentile_10,
            payer.percentile_90,
            payer.allowed_count,
            payer.methodology,
        ];
        if relevant_columns
            .iter()
            .all(|column| csv_profile_value(record, *column).is_empty())
        {
            continue;
        }
        let standard_charge_dollar = optional_decimal(
            csv_profile_value(record, payer.standard_charge_dollar),
            "standard_charge_dollar",
        )?;
        let has_standard_charge_dollar = standard_charge_dollar.is_some();
        let estimated_amount_value = csv_profile_value(record, payer.estimated_amount);
        if profile == CmsProfile::V3 && !estimated_amount_value.is_empty() {
            return Err(invalid("estimated_amount is not valid for CMS V3"));
        }
        let parsed = PayerChargeRow {
            payer_name: payer.payer_name.clone(),
            plan_name: optional_text(&payer.plan_name),
            negotiated_rate_term: payer.negotiated_rate_term.clone(),
            standard_charge_dollar,
            standard_charge_percentage: optional_decimal(
                csv_profile_value(record, payer.standard_charge_percentage),
                "standard_charge_percentage",
            )?,
            standard_charge_algorithm: optional_text(csv_profile_value(
                record,
                payer.standard_charge_algorithm,
            )),
            estimated_amount: match canonical_decimal_text(estimated_amount_value) {
                None if estimated_amount_value.is_empty() => None,
                None => {
                    return Err(invalid("estimated_amount must be an exact decimal number"));
                }
                Some(value)
                    if value == "0"
                        && profile == CmsProfile::V2
                        && has_standard_charge_dollar
                        && !estimated_amount_value.starts_with('-') =>
                {
                    None
                }
                Some(value) if value == "0" || value.starts_with('-') => {
                    return Err(invalid("estimated_amount must be greater than zero"));
                }
                Some(value) => Some(value),
            },
            median_amount: optional_decimal(
                csv_profile_value(record, payer.median_amount),
                "median_amount",
            )?,
            percentile_10: optional_decimal(
                csv_profile_value(record, payer.percentile_10),
                "10th_percentile",
            )?,
            percentile_90: optional_decimal(
                csv_profile_value(record, payer.percentile_90),
                "90th_percentile",
            )?,
            allowed_count: optional_text(csv_profile_value(record, payer.allowed_count))
                .as_deref()
                .map(|value| allowed_count(value, true))
                .transpose()?,
            methodology: csv_profile_value(record, payer.methodology).to_owned(),
            additional_payer_notes: optional_text(csv_profile_value(
                record,
                payer.additional_payer_notes,
            )),
        };
        if !payer_has_charge(&parsed) {
            validate_charge_free_csv_payer(&parsed, None)?;
            continue;
        }
        payers.push(validate_csv_payer(
            parsed,
            None,
            true,
            profile,
            requires_estimated_amount,
        )?);
    }
    Ok(payers)
}

pub(super) fn parse_tall_records<R: Read>(
    records: csv::StringRecordsIter<'_, R>,
    version_id: &str,
    columns: &TallCsvColumns,
    max_fanout_rows: usize,
    outputs: &mut CopyOutputs,
) -> io::Result<()> {
    let mut current_service: Option<ServiceRow> = None;
    let mut service_ordinal = 0u64;
    let mut next_service_ordinal = 0u64;
    let mut next_charge_ordinal = 0u64;
    let mut charge_accumulator: Option<ChargeAccumulator> = None;
    let mut service_row_count = 0u64;
    let mut current_modifier: Option<ModifierRow> = None;
    let mut modifier_ordinal = 0u64;
    let mut next_modifier_ordinal = 0u64;
    let mut modifier_payer_ordinal = 0u64;
    for record in records {
        let record = record.map_err(to_io_error)?;
        if record.iter().all(|value| value.trim().is_empty()) {
            continue;
        }
        if !csv_row_has_code(&record, &columns.common) {
            flush_charge(&mut charge_accumulator, outputs, version_id)?;
            let mut modifier = parse_csv_modifier(&record, &columns.common)?;
            let payer = match parse_tall_modifier_payer(&record, columns)? {
                TallModifierPayerOutcome::Absent => None,
                TallModifierPayerOutcome::EmptyNamedPayer => {
                    if modifier.additional_generic_notes.is_none() {
                        current_service = None;
                        continue;
                    }
                    None
                }
                TallModifierPayerOutcome::Present(payer) => Some(payer),
            };
            if payer.is_some() && columns.additional_payer_notes.is_none() {
                modifier.additional_generic_notes = None;
            }
            if payer.is_none() && modifier.additional_generic_notes.is_none() {
                return Err(invalid(
                    "CSV modifier information requires a payer adjustment or generic note",
                ));
            }
            if current_modifier.as_ref() != Some(&modifier) {
                modifier_ordinal = next_modifier_ordinal;
                next_modifier_ordinal = next_modifier_ordinal.saturating_add(1);
                modifier_payer_ordinal = 0;
                emit_modifier(outputs, version_id, modifier_ordinal, &modifier)?;
                current_modifier = Some(modifier);
            }
            if let Some(payer) = payer {
                emit_modifier_payer(
                    outputs,
                    version_id,
                    modifier_ordinal,
                    modifier_payer_ordinal,
                    &payer,
                )?;
                modifier_payer_ordinal = modifier_payer_ordinal.saturating_add(1);
            }
            current_service = None;
            continue;
        }
        service_row_count = service_row_count.saturating_add(1);
        current_modifier = None;
        let service = parse_csv_service(&record, &columns.common, columns.profile)?;
        let mut raw_charge = parse_csv_charge(&record, &columns.common, max_fanout_rows)?;
        let payer = parse_tall_payer(
            &record,
            columns,
            raw_charge.additional_generic_notes.as_deref(),
        )?;
        if payer.is_some() && columns.additional_payer_notes.is_none() {
            // Legacy one-column tall notes belong to the payer; explicit columns stay separate.
            raw_charge.additional_generic_notes = None;
        }
        let payers = payer.into_iter().collect::<Vec<_>>();
        let historical_tall =
            columns.profile == CmsProfile::V2 && !columns.requires_estimated_amount;
        let charge = if historical_tall {
            // Historical tall files may leave unavailable payer rates blank inside a charge group.
            // Validate fields now and require an actual charge when that contiguous group is emitted.
            validate_charge_fields(raw_charge, &payers, true)?
        } else {
            validate_charge(raw_charge, &payers, true)?
        };

        let new_service = current_service.as_ref() != Some(&service);
        if new_service {
            flush_charge(&mut charge_accumulator, outputs, version_id)?;
            service_ordinal = next_service_ordinal;
            next_service_ordinal = next_service_ordinal.saturating_add(1);
            emit_service(outputs, version_id, service_ordinal, &service)?;
            current_service = Some(service);
            next_charge_ordinal = 0;
        }
        if charge_accumulator.as_ref().is_some_and(|current| {
            current.can_merge(&charge, &payers)
                || historical_tall
                    && current.charge == charge
                    && charge.gross_charge.is_none()
                    && charge.discounted_cash.is_none()
                    && (current.payers.is_empty() || payers.is_empty())
        }) {
            charge_accumulator
                .as_mut()
                .expect("charge accumulator exists")
                .merge(charge, payers, max_fanout_rows)?;
        } else {
            flush_charge(&mut charge_accumulator, outputs, version_id)?;
            let charge_ordinal = next_charge_ordinal;
            next_charge_ordinal = next_charge_ordinal.saturating_add(1);
            charge_accumulator = Some(ChargeAccumulator {
                service_ordinal,
                charge_ordinal,
                charge,
                payers,
            });
        }
    }
    flush_charge(&mut charge_accumulator, outputs, version_id)?;
    if service_row_count == 0 {
        return Err(invalid("CSV MRF contains no standard charge rows"));
    }
    Ok(())
}
