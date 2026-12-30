use super::*;

#[derive(Debug, Serialize)]
pub struct CopyArtifactSummary {
    pub(super) kind: &'static str,
    pub(super) path: String,
    pub(super) rows: u64,
    pub(super) bytes: u64,
    pub(super) sha256: String,
}

#[derive(Debug, Serialize)]
pub struct HospitalMrfSummary {
    pub(super) contract: &'static str,
    pub(super) version_id: String,
    pub(super) schema_version: String,
    pub(super) schema_revision: &'static str,
    pub(super) format: &'static str,
    pub(super) compressed_input_bytes: u64,
    pub(super) max_fanout_rows: usize,
    pub(super) max_decompressed_bytes: u64,
    pub(super) max_output_bytes: u64,
    pub(super) artifacts: Vec<CopyArtifactSummary>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(super) root: Option<PackedRootSummary>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum HospitalMrfOutputMode {
    Legacy,
    Packed,
}

pub(super) struct HospitalMrfArtifacts {
    pub(super) artifacts: Vec<CopyArtifactSummary>,
    pub(super) root: Option<PackedRootSummary>,
    pub(super) schema_version: String,
}

pub fn run_hospital_mrf_cli(args: &[String]) -> io::Result<()> {
    let output_mode = match args {
        [_, _, _, _, _, _] => HospitalMrfOutputMode::Legacy,
        [_, _, _, _, _, _, mode] if mode == "packed" => HospitalMrfOutputMode::Packed,
        _ => {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "usage: ptg2_scanner --hospital-mrf-copy <json|csv-tall|csv-wide> <version_id> <input_path> <output_directory> <max_decompressed_bytes> <max_output_bytes> [packed]",
            ));
        }
    };
    let format = InputFormat::parse(&args[0])?;
    let max_decompressed_bytes = parse_positive_bytes(&args[4], "max_decompressed_bytes")?;
    let max_output_bytes = parse_max_output_bytes(&args[5])?;
    let summary = import_hospital_mrf_with_output_mode(
        format,
        &args[1],
        Path::new(&args[2]),
        Path::new(&args[3]),
        HospitalMrfLimits::new(
            DEFAULT_MAX_FANOUT_ROWS,
            max_decompressed_bytes,
            max_output_bytes,
        ),
        output_mode,
    )?;
    let stdout = io::stdout();
    let mut writer = BufWriter::new(stdout.lock());
    serde_json::to_writer(&mut writer, &summary).map_err(to_io_error)?;
    writer.write_all(b"\n")?;
    writer.flush()
}

#[cfg(test)]
pub(super) fn import_hospital_mrf(
    format: InputFormat,
    version_id: &str,
    input_path: &Path,
    output_directory: &Path,
    max_output_bytes: u64,
) -> io::Result<HospitalMrfSummary> {
    import_hospital_mrf_with_limits(
        format,
        version_id,
        input_path,
        output_directory,
        DEFAULT_MAX_FANOUT_ROWS,
        DEFAULT_MAX_DECOMPRESSED_BYTES,
        max_output_bytes,
    )
}

#[cfg(test)]
pub(super) fn import_hospital_mrf_with_limits(
    format: InputFormat,
    version_id: &str,
    input_path: &Path,
    output_directory: &Path,
    max_fanout_rows: usize,
    max_decompressed_bytes: u64,
    max_output_bytes: u64,
) -> io::Result<HospitalMrfSummary> {
    import_hospital_mrf_with_output_mode(
        format,
        version_id,
        input_path,
        output_directory,
        HospitalMrfLimits::new(max_fanout_rows, max_decompressed_bytes, max_output_bytes),
        HospitalMrfOutputMode::Legacy,
    )
}

pub(super) fn import_hospital_mrf_with_output_mode(
    format: InputFormat,
    version_id: &str,
    input_path: &Path,
    output_directory: &Path,
    limits: HospitalMrfLimits,
    output_mode: HospitalMrfOutputMode,
) -> io::Result<HospitalMrfSummary> {
    if limits.max_fanout_rows == 0 {
        return Err(invalid("hospital MRF max fanout rows must be positive"));
    }
    if limits.max_output_bytes == 0 {
        return Err(invalid("hospital MRF max output bytes must be positive"));
    }
    if limits.max_decompressed_bytes == 0 {
        return Err(invalid(
            "hospital MRF max decompressed bytes must be positive",
        ));
    }
    let version_id = required_text(version_id, "version_id")?;
    if version_id.len() > MAX_VERSION_ID_BYTES {
        return Err(invalid("version_id exceeds 64 UTF-8 bytes"));
    }
    let (compressed_input_bytes, outputs) = if is_zip(input_path)? {
        import_zip_payload(
            format,
            version_id,
            input_path,
            output_directory,
            limits,
            output_mode,
        )?
    } else {
        let compressed_input_bytes = Arc::new(AtomicU64::new(0));
        let reader = open_full_scan_reader(
            input_path,
            Arc::clone(&compressed_input_bytes),
            &RapidgzipConfig::default(),
        )?;
        let outputs = parse_hospital_payload_with_output_mode(
            format,
            reader,
            version_id,
            output_directory,
            limits,
            output_mode,
        )?;
        (compressed_input_bytes.load(Ordering::Relaxed), outputs)
    };

    let (contract, schema_revision) = match output_mode {
        HospitalMrfOutputMode::Legacy => {
            ("hospital-mrf-copy-v2-v3-v2", HOSPITAL_MRF_SCHEMA_REVISION)
        }
        HospitalMrfOutputMode::Packed => (
            "hospital-mrf-copy-v2-v3-packed-v8",
            HOSPITAL_MRF_PACKED_SCHEMA_REVISION,
        ),
    };

    Ok(HospitalMrfSummary {
        contract,
        version_id: version_id.to_owned(),
        schema_version: outputs.schema_version,
        schema_revision,
        format: format.as_str(),
        compressed_input_bytes,
        max_fanout_rows: limits.max_fanout_rows,
        max_decompressed_bytes: limits.max_decompressed_bytes,
        max_output_bytes: limits.max_output_bytes,
        artifacts: outputs.artifacts,
        root: outputs.root,
    })
}

#[cfg(test)]
pub(super) fn parse_hospital_payload_with_limits<R: Read>(
    format: InputFormat,
    reader: R,
    version_id: &str,
    output_directory: &Path,
    limits: HospitalMrfLimits,
) -> io::Result<Vec<CopyArtifactSummary>> {
    Ok(parse_hospital_payload_with_output_mode(
        format,
        reader,
        version_id,
        output_directory,
        limits,
        HospitalMrfOutputMode::Legacy,
    )?
    .artifacts)
}

pub(super) fn parse_hospital_payload_with_output_mode<R: Read>(
    format: InputFormat,
    reader: R,
    version_id: &str,
    output_directory: &Path,
    limits: HospitalMrfLimits,
    output_mode: HospitalMrfOutputMode,
) -> io::Result<HospitalMrfArtifacts> {
    let mut outputs = CopyOutputs::create(
        output_directory,
        version_id,
        limits.max_output_bytes,
        output_mode,
    )?;
    let reader = HospitalMrfTextReader::new(BoundedDecompressedReader::new(
        reader,
        limits.max_decompressed_bytes,
    ));
    let schema_version = match format {
        InputFormat::Json => parse_json(
            BoundedJsonStringReader::new(reader, limits.max_input_value_bytes),
            version_id,
            limits.max_fanout_rows,
            &mut outputs,
        )?,
        InputFormat::TallCsv => parse_csv(
            BoundedCsvRecordReader::new(reader, limits.max_input_value_bytes),
            version_id,
            false,
            limits.max_fanout_rows,
            &mut outputs,
        )?,
        InputFormat::WideCsv => parse_csv(
            BoundedCsvRecordReader::new(reader, limits.max_input_value_bytes),
            version_id,
            true,
            limits.max_fanout_rows,
            &mut outputs,
        )?,
    };
    outputs.finish(schema_version)
}

pub(super) fn parse_max_output_bytes(value: &str) -> io::Result<u64> {
    parse_positive_bytes(value, "max_output_bytes")
}

fn parse_positive_bytes(value: &str, name: &str) -> io::Result<u64> {
    match value.parse::<u64>() {
        Ok(value) if value > 0 => Ok(value),
        _ => Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            format!("{name} must be a positive integer"),
        )),
    }
}

pub(super) fn hex_digest(bytes: &[u8]) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut text = String::with_capacity(bytes.len() * 2);
    for byte in bytes {
        text.push(HEX[(byte >> 4) as usize] as char);
        text.push(HEX[(byte & 0x0f) as usize] as char);
    }
    text
}

pub(super) fn required_text<'a>(value: &'a str, field: &str) -> io::Result<&'a str> {
    let value = value.trim();
    if value.is_empty() {
        Err(invalid(format!("{field} must be a non-empty string")))
    } else {
        Ok(value)
    }
}

pub(super) fn optional_text(value: &str) -> Option<String> {
    let value = value.trim();
    (!value.is_empty()).then(|| value.to_owned())
}

pub(super) fn positive_decimal(value: &str, field: &str) -> io::Result<String> {
    let Some(canonical) = canonical_decimal_text(value.trim()) else {
        return Err(invalid(format!("{field} must be an exact decimal number")));
    };
    if canonical == "0" || canonical.starts_with('-') {
        return Err(invalid(format!("{field} must be greater than zero")));
    }
    Ok(canonical)
}

pub(super) fn nonnegative_decimal(value: &str, field: &str) -> io::Result<String> {
    let Some(canonical) = canonical_decimal_text(value.trim()) else {
        return Err(invalid(format!("{field} must be an exact decimal number")));
    };
    if canonical.starts_with('-') {
        return Err(invalid(format!("{field} must be zero or greater")));
    }
    Ok(canonical)
}

pub(super) fn optional_decimal(value: &str, field: &str) -> io::Result<Option<String>> {
    match optional_text(value) {
        Some(value) => positive_decimal(&value, field).map(Some),
        None => Ok(None),
    }
}

pub(super) fn optional_json_decimal(
    value: Option<&Number>,
    field: &str,
) -> io::Result<Option<String>> {
    value
        .map(|number| positive_decimal(number.as_str(), field))
        .transpose()
}

pub(super) fn allowed_count(value: &str, normalize_case: bool) -> io::Result<String> {
    let value = if normalize_case {
        required_text(value, "count")?
    } else if value.is_empty() {
        return Err(invalid("count must be a non-empty string"));
    } else {
        value
    };
    if value == "0" {
        return Ok(value.to_owned());
    }
    if (normalize_case && value.eq_ignore_ascii_case("1 through 10"))
        || (!normalize_case && value == "1 through 10")
    {
        return Ok("1 through 10".to_owned());
    }
    if value.starts_with('0') || !value.bytes().all(|byte| byte.is_ascii_digit()) {
        return Err(invalid(
            "count must be 0, 1 through 10, or an integer greater than or equal to 11",
        ));
    }
    if value.len() == 1 || (value.len() == 2 && value.as_bytes()[0] == b'1' && value < "11") {
        return Err(invalid(
            "count values from 1 through 10 must use the literal 1 through 10",
        ));
    }
    Ok(value.to_owned())
}

pub(super) fn canonical_setting(value: &str, normalize_case: bool) -> io::Result<String> {
    let value = if normalize_case {
        value.trim().to_ascii_lowercase()
    } else {
        value.to_owned()
    };
    match value.as_str() {
        "inpatient" => Ok("inpatient".to_owned()),
        "outpatient" => Ok("outpatient".to_owned()),
        "both" => Ok("both".to_owned()),
        _ => Err(invalid("setting must be inpatient, outpatient, or both")),
    }
}

pub(super) fn canonical_methodology(value: &str, normalize_case: bool) -> io::Result<String> {
    let value = if normalize_case {
        match value.trim().to_ascii_lowercase().as_str() {
            "percent of total billed charge"
            | "percent ot total billed charges"
            | "percent of billed charges"
            | "percent of total charges"
            | "percent of total billed chargers" => "percent of total billed charges".to_owned(),
            normalized => normalized.to_owned(),
        }
    } else {
        value.to_owned()
    };
    if matches!(
        value.as_str(),
        "case rate" | "fee schedule" | "percent of total billed charges" | "per diem" | "other"
    ) {
        Ok(value)
    } else {
        Err(invalid("invalid standard charge methodology"))
    }
}

pub(super) fn canonical_code_type(value: &str, normalize_case: bool) -> io::Result<String> {
    let value = if normalize_case {
        value.trim().to_ascii_uppercase()
    } else {
        value.to_owned()
    };
    if matches!(
        value.as_str(),
        "CPT"
            | "HCPCS"
            | "ICD"
            | "DRG"
            | "MS-DRG"
            | "R-DRG"
            | "S-DRG"
            | "APS-DRG"
            | "AP-DRG"
            | "APR-DRG"
            | "TRIS-DRG"
            | "APC"
            | "NDC"
            | "HIPPS"
            | "LOCAL"
            | "EAPG"
            | "CDT"
            | "RC"
            | "CDM"
            | "CMG"
            | "MS-LTC-DRG"
    ) {
        Ok(value)
    } else {
        Err(invalid("invalid code type"))
    }
}

pub(super) fn canonical_drug_type(value: &str, normalize_case: bool) -> io::Result<String> {
    let value = if normalize_case {
        value.trim().to_ascii_uppercase()
    } else {
        value.to_owned()
    };
    if matches!(
        value.as_str(),
        "GR" | "ML" | "ME" | "UN" | "F2" | "GM" | "EA"
    ) {
        Ok(value)
    } else {
        Err(invalid("invalid drug type of measurement"))
    }
}

pub(super) fn canonical_billing_class(value: &str, normalize_case: bool) -> io::Result<String> {
    let value = if normalize_case { value.trim() } else { value };
    let value = value.to_ascii_lowercase();
    match value.as_str() {
        "professional" | "facility" | "both" => Ok(value),
        "hospital" | "facilty" if normalize_case => Ok("facility".to_owned()),
        _ => Err(invalid(
            "billing_class must be professional, facility, or both",
        )),
    }
}
