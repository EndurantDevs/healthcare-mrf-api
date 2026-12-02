// Licensed under the HealthPorta Non-Commercial License (see LICENSE).
//! High-throughput CSV NPI bucket partitioning and integer column scanning.

use csv::{ByteRecord, ReaderBuilder, WriterBuilder};
use std::collections::{HashMap, HashSet};
use std::fs::File;
use std::io::{BufReader, BufWriter, Read};
use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering};

const MAX_NPI: i64 = 9_999_999_999;
const READER_BUFFER_BYTES: usize = 256 * 1024;
const WRITER_BUFFER_BYTES: usize = 256 * 1024;

// Non-ASCII Unicode General Category Nd (Decimal_Number) zero codepoints from Unicode / Python 3.14.
const UNICODE_ND_ZEROS: [u32; 75] = [
    0x0660, 0x06F0, 0x07C0, 0x0966, 0x09E6, 0x0A66, 0x0AE6, 0x0B66, 0x0BE6, 0x0C66, 0x0CE6, 0x0D66,
    0x0DE6, 0x0E50, 0x0ED0, 0x0F20, 0x1040, 0x1090, 0x17E0, 0x1810, 0x1946, 0x19D0, 0x1A80, 0x1A90,
    0x1B50, 0x1BB0, 0x1C40, 0x1C50, 0xA620, 0xA8D0, 0xA900, 0xA9D0, 0xA9F0, 0xAA50, 0xABF0, 0xFF10,
    0x104A0, 0x10D30, 0x10D40, 0x11066, 0x110F0, 0x11136, 0x111D0, 0x112F0, 0x11450, 0x114D0,
    0x11650, 0x116C0, 0x116D0, 0x116DA, 0x11730, 0x118E0, 0x11950, 0x11BF0, 0x11C50, 0x11D50,
    0x11DA0, 0x11F50, 0x16130, 0x16A60, 0x16AC0, 0x16B50, 0x16D70, 0x1CCF0, 0x1D7CE, 0x1D7D8,
    0x1D7E2, 0x1D7EC, 0x1D7F6, 0x1E140, 0x1E2F0, 0x1E4F0, 0x1E5F1, 0x1E950, 0x1FBF0,
];

#[derive(Debug)]
pub enum CsvStagingError {
    Io(std::io::Error),
    Utf8(Vec<u8>, std::str::Utf8Error),
    Invalid(String),
    Cancelled,
}

impl From<std::io::Error> for CsvStagingError {
    fn from(err: std::io::Error) -> Self {
        Self::Io(err)
    }
}

impl From<csv::Error> for CsvStagingError {
    fn from(err: csv::Error) -> Self {
        match err.into_kind() {
            csv::ErrorKind::Io(io_err) => Self::Io(io_err),
            other => Self::Invalid(format!("{other:?}")),
        }
    }
}

fn is_python_whitespace(ch: char) -> bool {
    ch.is_whitespace() || matches!(ch, '\u{001c}'..='\u{001f}')
}

fn unicode_decimal_digit(ch: char) -> Option<u8> {
    if ch.is_ascii_digit() {
        return Some((ch as u8) - b'0');
    }
    let cp = ch as u32;
    if cp < UNICODE_ND_ZEROS[0] {
        return None;
    }
    let idx = UNICODE_ND_ZEROS.partition_point(|&base| base <= cp);
    if idx == 0 {
        return None;
    }
    let offset = cp - UNICODE_ND_ZEROS[idx - 1];
    (offset < 10).then_some(offset as u8)
}

fn validate_utf8_record(record: &ByteRecord) -> Result<(), CsvStagingError> {
    for field in record.iter() {
        if let Err(err) = std::str::from_utf8(field) {
            return Err(CsvStagingError::Utf8(field.to_vec(), err));
        }
    }
    Ok(())
}

pub fn parse_npi_bytes(raw: &[u8]) -> Option<i64> {
    if raw.is_empty() || raw == b"*" || raw == b"NA" {
        return None;
    }
    let text = std::str::from_utf8(raw).ok()?;
    let trimmed = text.trim_matches(is_python_whitespace);
    if trimmed.is_empty() {
        return None;
    }
    let mut npi: i64 = 0;
    let mut int_digits: usize = 0;
    let mut seen_dot = false;
    let mut frac_zeros: usize = 0;
    for ch in trimmed.chars() {
        if ch == ',' {
            continue;
        }
        if !seen_dot {
            if ch == '.' {
                if int_digits == 0 {
                    return None;
                }
                seen_dot = true;
            } else {
                let digit = unicode_decimal_digit(ch)?;
                int_digits += 1;
                if int_digits > 10 {
                    return None;
                }
                npi = npi * 10 + i64::from(digit);
            }
        } else if ch == '0' {
            frac_zeros += 1;
        } else {
            return None;
        }
    }
    if int_digits == 0 || (seen_dot && frac_zeros == 0) {
        return None;
    }
    if npi <= 0 || npi > MAX_NPI {
        return None;
    }
    Some(npi)
}

fn parse_python_int_i64(raw: &str) -> Result<i64, CsvStagingError> {
    let trimmed = raw.trim_matches(is_python_whitespace);
    if trimmed.is_empty() {
        return Err(CsvStagingError::Invalid(
            "invalid literal for int() with base 10".to_owned(),
        ));
    }
    let (is_neg, rest) = if let Some(stripped) = trimmed.strip_prefix('-') {
        (true, stripped)
    } else if let Some(stripped) = trimmed.strip_prefix('+') {
        (false, stripped)
    } else {
        (false, trimmed)
    };
    let mut value: i64 = 0;
    let mut saw_digit = false;
    let mut prev_underscore = false;
    for ch in rest.chars() {
        if ch == '_' {
            if !saw_digit || prev_underscore {
                return Err(CsvStagingError::Invalid(
                    "invalid literal for int() with base 10".to_owned(),
                ));
            }
            prev_underscore = true;
            continue;
        }
        let Some(digit) = unicode_decimal_digit(ch) else {
            return Err(CsvStagingError::Invalid(
                "invalid literal for int() with base 10".to_owned(),
            ));
        };
        prev_underscore = false;
        saw_digit = true;
        value = value
            .checked_mul(10)
            .and_then(|acc| {
                if is_neg {
                    acc.checked_sub(i64::from(digit))
                } else {
                    acc.checked_add(i64::from(digit))
                }
            })
            .ok_or_else(|| {
                CsvStagingError::Invalid("integer value overflows 64-bit range".to_owned())
            })?;
    }
    if !saw_digit || prev_underscore {
        return Err(CsvStagingError::Invalid(
            "invalid literal for int() with base 10".to_owned(),
        ));
    }
    Ok(value)
}

fn open_utf8_sig_reader(source_path: &Path) -> Result<BufReader<File>, CsvStagingError> {
    let file = File::open(source_path)?;
    let mut reader = BufReader::with_capacity(READER_BUFFER_BYTES, file);
    let mut bom = [0u8; 3];
    let read_len = peek_prefix(&mut reader, &mut bom)?;
    if read_len == 3 && bom == [0xEF, 0xBB, 0xBF] {
        let mut discard = [0u8; 3];
        reader.read_exact(&mut discard)?;
    }
    Ok(reader)
}

fn peek_prefix(reader: &mut BufReader<File>, out: &mut [u8; 3]) -> std::io::Result<usize> {
    use std::io::BufRead;
    let buf = reader.fill_buf()?;
    let count = buf.len().min(3);
    out[..count].copy_from_slice(&buf[..count]);
    Ok(count)
}

pub struct PartitionedCsvSummary {
    pub row_counts_by_bucket: Vec<(usize, usize)>,
    pub parsed_rows: usize,
    pub accepted_rows: usize,
}

pub fn partition_csv_by_npi(
    source_path: &Path,
    chunks_dir: &Path,
    bucket_count: usize,
    npi_column_candidates: &[String],
    row_limit: Option<usize>,
    cancel_flag: Option<&AtomicBool>,
) -> Result<PartitionedCsvSummary, CsvStagingError> {
    if bucket_count == 0 {
        return Err(CsvStagingError::Invalid(
            "bucket_count must be positive".to_owned(),
        ));
    }
    let buffered = open_utf8_sig_reader(source_path)?;
    let mut csv_reader = ReaderBuilder::new()
        .has_headers(true)
        .flexible(true)
        .from_reader(buffered);
    let headers = csv_reader.byte_headers()?.clone();
    validate_utf8_record(&headers)?;
    if headers.is_empty() {
        return Ok(PartitionedCsvSummary {
            row_counts_by_bucket: Vec::new(),
            parsed_rows: 0,
            accepted_rows: 0,
        });
    }
    let header_len = headers.len();
    let npi_col_idx = npi_column_candidates
        .iter()
        .find_map(|candidate| headers.iter().position(|col| col == candidate.as_bytes()));

    let mut writers_by_bucket: HashMap<usize, csv::Writer<BufWriter<File>>> = HashMap::new();
    let mut counts_by_bucket: Vec<usize> = vec![0; bucket_count];
    let mut parsed_rows = 0usize;
    let mut accepted_rows = 0usize;
    let mut record = ByteRecord::new();

    while csv_reader.read_byte_record(&mut record)? {
        if cancel_flag.is_some_and(|flag| flag.load(Ordering::Relaxed)) {
            return Err(CsvStagingError::Cancelled);
        }
        validate_utf8_record(&record)?;
        parsed_rows += 1;
        if let Some(limit) = row_limit
            && accepted_rows >= limit
        {
            break;
        }
        let Some(col_idx) = npi_col_idx else {
            continue;
        };
        let Some(raw_npi) = record.get(col_idx) else {
            continue;
        };
        let Some(npi) = parse_npi_bytes(raw_npi) else {
            continue;
        };
        let bucket = (npi.unsigned_abs() as usize) % bucket_count;
        let writer = match writers_by_bucket.entry(bucket) {
            std::collections::hash_map::Entry::Occupied(entry) => entry.into_mut(),
            std::collections::hash_map::Entry::Vacant(entry) => {
                let chunk_path = chunks_dir.join(format!("chunk_{bucket:05}.csv"));
                let out_file = File::create(&chunk_path)?;
                let mut csv_writer = WriterBuilder::new()
                    .has_headers(false)
                    .from_writer(BufWriter::with_capacity(WRITER_BUFFER_BYTES, out_file));
                csv_writer.write_byte_record(&headers)?;
                entry.insert(csv_writer)
            }
        };
        if record.len() == header_len {
            writer.write_byte_record(&record)?;
        } else {
            let normalized_fields = (0..header_len).map(|idx| record.get(idx).unwrap_or(b""));
            writer.write_record(normalized_fields)?;
        }
        counts_by_bucket[bucket] += 1;
        accepted_rows += 1;
    }

    for (_, mut writer) in writers_by_bucket {
        writer.flush()?;
    }

    let non_empty_buckets = counts_by_bucket
        .into_iter()
        .enumerate()
        .filter(|(_, count)| *count > 0)
        .collect();
    Ok(PartitionedCsvSummary {
        row_counts_by_bucket: non_empty_buckets,
        parsed_rows,
        accepted_rows,
    })
}

pub fn scan_csv_positive_int_column(
    source_path: &Path,
    column_name: &str,
) -> Result<Vec<i64>, CsvStagingError> {
    let buffered = open_utf8_sig_reader(source_path)?;
    let mut csv_reader = ReaderBuilder::new()
        .has_headers(true)
        .flexible(true)
        .from_reader(buffered);
    let headers = csv_reader.byte_headers()?.clone();
    validate_utf8_record(&headers)?;
    let Some(col_idx) = headers.iter().position(|col| col == column_name.as_bytes()) else {
        return Ok(Vec::new());
    };
    let mut unique_values = HashSet::new();
    let mut record = ByteRecord::new();
    while csv_reader.read_byte_record(&mut record)? {
        validate_utf8_record(&record)?;
        let Some(raw_val) = record.get(col_idx) else {
            continue;
        };
        if raw_val.is_empty() {
            continue;
        }
        let text = std::str::from_utf8(raw_val)
            .map_err(|err| CsvStagingError::Utf8(raw_val.to_vec(), err))?;
        let parsed = parse_python_int_i64(text)?;
        unique_values.insert(parsed);
    }
    Ok(unique_values.into_iter().collect())
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::tempdir;

    #[test]
    fn parses_npi_formats_and_partitions_flexible_csv() {
        assert_eq!(parse_npi_bytes(b"1234567890"), Some(1_234_567_890));
        assert_eq!(parse_npi_bytes(b" 1,234,567,890.00 "), Some(1_234_567_890));
        assert_eq!(
            parse_npi_bytes("\u{00a0}1234567890\u{00a0}".as_bytes()),
            Some(1_234_567_890)
        );
        assert_eq!(
            parse_npi_bytes(
                "\u{ff11}\u{ff12}\u{ff13}\u{ff14}\u{ff15}\u{ff16}\u{ff17}\u{ff18}\u{ff19}\u{ff10}"
                    .as_bytes()
            ),
            Some(1_234_567_890)
        );
        let long_decimal = format!("1234567890.{}", "0".repeat(48));
        assert_eq!(
            parse_npi_bytes(long_decimal.as_bytes()),
            Some(1_234_567_890)
        );
        assert_eq!(parse_npi_bytes(b"1234567890."), None);
        assert_eq!(parse_npi_bytes(b"1234567890.01"), None);
        assert_eq!(parse_npi_bytes(b"00000000001"), None);
        assert_eq!(parse_npi_bytes(b"*"), None);
        assert_eq!(parse_npi_bytes(b"NA"), None);
        assert_eq!(parse_npi_bytes(b"0"), None);

        let dir = tempdir().unwrap();
        let src = dir.path().join("input.csv");
        std::fs::write(
            &src,
            b"\xef\xbb\xbfRndrng_NPI,Code\n1000000001,99213,EXTRA\n*,99214\n1000000002\n",
        )
        .unwrap();
        let chunks = dir.path().join("chunks");
        std::fs::create_dir(&chunks).unwrap();
        let summary =
            partition_csv_by_npi(&src, &chunks, 4, &["Rndrng_NPI".to_owned()], None, None).unwrap();
        assert_eq!(summary.parsed_rows, 3);
        assert_eq!(summary.accepted_rows, 2);
        assert_eq!(summary.row_counts_by_bucket, vec![(1, 1), (2, 1)]);
    }

    #[test]
    fn validates_utf8_python_int_syntax_whitespace_and_deduplication() {
        let dir = tempdir().unwrap();
        let valid_src = dir.path().join("ints.csv");
        std::fs::write(
            &valid_src,
            "NPI,Note\n1_234_567_890,ok\n1234567890,dup\n\u{ff11}\u{ff10}\u{ff10}\u{ff10}\u{ff10}\u{ff10}\u{ff10}\u{ff10}\u{ff10}\u{ff12},fw\n,empty\n",
        )
        .unwrap();
        let mut scanned = scan_csv_positive_int_column(&valid_src, "NPI").unwrap();
        scanned.sort_unstable();
        assert_eq!(scanned, vec![1_000_000_002, 1_234_567_890]);

        let ws_src = dir.path().join("ws.csv");
        std::fs::write(&ws_src, b"NPI,Note\n   ,bad\n").unwrap();
        assert!(matches!(
            scan_csv_positive_int_column(&ws_src, "NPI"),
            Err(CsvStagingError::Invalid(_))
        ));

        let bad_utf8_src = dir.path().join("bad_utf8.csv");
        std::fs::write(&bad_utf8_src, b"Rndrng_NPI,Note\n1000000001,\xff\n").unwrap();
        let chunks = dir.path().join("chunks");
        std::fs::create_dir(&chunks).unwrap();
        assert!(matches!(
            partition_csv_by_npi(
                &bad_utf8_src,
                &chunks,
                2,
                &["Rndrng_NPI".to_owned()],
                None,
                None
            ),
            Err(CsvStagingError::Utf8(_, _))
        ));
        assert!(matches!(
            partition_csv_by_npi(
                &dir.path().join("missing.csv"),
                &chunks,
                2,
                &["Rndrng_NPI".to_owned()],
                None,
                None,
            ),
            Err(CsvStagingError::Io(_))
        ));
    }
}
