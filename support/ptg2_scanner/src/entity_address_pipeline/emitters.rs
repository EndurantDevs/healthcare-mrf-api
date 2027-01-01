//! PostgreSQL COPY text emitters for `entity_address_unified`,
//! `entity_address_evidence`, and V14 corroboration `--stage` shards.

use std::collections::HashMap;
use std::fs::File;
use std::io::{self, BufWriter, Write};
use std::path::Path;

use crate::copy_format::pg_text_copy_field;
use crate::entity_address_pipeline::aggregate::{
    UnifiedStageEntry, ADDRESS_FORMAT_SOURCE, ADDRESS_FORMAT_VERSION, PENDING_LABEL_SOURCE,
};
use crate::entity_address_pipeline::archive_index::ArchiveGapRecord;
use crate::entity_address_pipeline::geohash::{format_pg_int_array, format_pg_text_array_copy};
use crate::entity_address_pipeline::raw_codec::RawBucketEntry;

fn opt_str_field(opt: Option<&str>) -> String {
    pg_text_copy_field(opt)
}

fn opt_i64_field(opt: Option<i64>) -> String {
    match opt {
        Some(num) => num.to_string(),
        None => r"\N".to_owned(),
    }
}

fn bool_field(flag: bool) -> &'static str {
    if flag {
        "t"
    } else {
        "f"
    }
}

/// Emit `stage_XX.tsv` matching the exact 59-column COPY projection expected by Python.
pub fn write_stage_shard_tsv(path: &Path, entries: &[UnifiedStageEntry]) -> io::Result<usize> {
    let file = File::create(path)?;
    let mut writer = BufWriter::with_capacity(512 * 1024, file);
    for entry in entries {
        let fields = [
            pg_text_copy_field(Some(&entry.entity_type)),
            pg_text_copy_field(Some(&entry.entity_id)),
            opt_i64_field(entry.npi),
            opt_i64_field(entry.inferred_npi),
            opt_str_field(entry.inference_confidence.as_deref()),
            opt_str_field(entry.inference_method.as_deref()),
            opt_str_field(entry.entity_name.as_deref()),
            opt_str_field(entry.entity_subtype.as_deref()),
            pg_text_copy_field(Some(&entry.location_key)),
            pg_text_copy_field(Some(&entry.row_origin)),
            pg_text_copy_field(Some(&entry.archive_identity_version)),
            pg_text_copy_field(Some(&entry.address_precision)),
            opt_str_field(entry.premise_key.as_deref()),
            opt_str_field(entry.zip5.as_deref()),
            opt_str_field(entry.state_code.as_deref()),
            opt_str_field(entry.city_norm.as_deref()),
            r"\N".to_owned(), // county_fips
            entry.source_mask.to_string(),
            entry.address_source_mask.to_string(),
            entry.source_count.to_string(),
            entry.independent_source_count.to_string(),
            bool_field(entry.multi_source_confirmed).to_owned(),
            entry.location_confidence_id.to_string(),
            entry.confidence_score.to_string(),
            entry.freshness_score.to_string(),
            format_pg_text_array_copy(&entry.address_sources),
            format_pg_text_array_copy(&entry.source_record_ids),
            format_pg_text_array_copy(&entry.aca_plan_array),
            format_pg_text_array_copy(&entry.aca_network_array),
            format_pg_text_array_copy(&entry.ptg_plan_array),
            format_pg_text_array_copy(&entry.ptg_source_array),
            format_pg_text_array_copy(&entry.group_plan_array),
            pg_text_copy_field(Some(&entry.base_address_version)),
            entry.checksum.to_string(),
            pg_text_copy_field(Some(&entry.row_type)),
            format_pg_int_array(&entry.taxonomy_array),
            format_pg_int_array(&entry.plans_network_array),
            format_pg_int_array(&entry.procedures_array),
            format_pg_int_array(&entry.medications_array),
            opt_str_field(entry.first_line.as_deref()),
            opt_str_field(entry.second_line.as_deref()),
            opt_str_field(entry.city_name.as_deref()),
            opt_str_field(entry.state_name.as_deref()),
            opt_str_field(entry.postal_code.as_deref()),
            pg_text_copy_field(Some(&entry.country_code)),
            opt_str_field(entry.telephone_number.as_deref()),
            opt_str_field(entry.fax_number.as_deref()),
            opt_str_field(entry.phone_number.as_deref()),
            opt_str_field(entry.phone_extension.as_deref()),
            opt_str_field(entry.fax_number_digits.as_deref()),
            opt_str_field(entry.fax_extension.as_deref()),
            opt_str_field(entry.formatted_address.as_deref()),
            if entry.formatted_address_pending {
                r"\N".to_owned()
            } else {
                ADDRESS_FORMAT_VERSION.to_string()
            },
            pg_text_copy_field(Some(if entry.formatted_address_pending {
                PENDING_LABEL_SOURCE
            } else {
                ADDRESS_FORMAT_SOURCE
            })),
            opt_str_field(entry.lat_text.as_deref()),
            opt_str_field(entry.lon_text.as_deref()),
            opt_str_field(entry.date_added.as_deref()),
            opt_str_field(entry.place_id.as_deref()),
            opt_str_field(entry.address_key.as_deref()),
            bool_field(entry.is_telehealth_only).to_owned(),
            opt_str_field(entry.updated_at.as_deref()),
            opt_str_field(entry.updated_at.as_deref()), // last_seen_at
        ];
        writeln!(writer, "{}", fields.join("\t"))?;
    }
    writer.flush()?;
    Ok(entries.len())
}

/// Emit `corrob_stage_XX.tsv` matching `copy_stage_export_sql` (16 columns) bit-for-bit.
pub fn write_corrob_stage_shard_tsv(
    path: &Path,
    entries: &[UnifiedStageEntry],
    npi_dates: &HashMap<i64, String>,
) -> io::Result<usize> {
    let file = File::create(path)?;
    let mut writer = BufWriter::with_capacity(256 * 1024, file);
    let mut emitted = 0usize;
    for entry in entries {
        if entry.entity_type != "npi" {
            continue;
        }
        let Some(npi) = entry.npi.or(entry.inferred_npi) else {
            continue;
        };
        let postal = entry
            .zip5
            .as_deref()
            .filter(|s| !s.is_empty())
            .or(entry.postal_code.as_deref());
        let corrob_type = if entry.is_telehealth_only {
            "mail"
        } else {
            entry.row_type.as_str()
        };
        let state_raw = entry
            .state_code
            .as_deref()
            .filter(|s| !s.is_empty())
            .or(entry.state_name.as_deref())
            .unwrap_or("")
            .trim();
        let state_2: String = state_raw
            .chars()
            .take(2)
            .map(|ch| ch.to_ascii_uppercase())
            .collect();
        let state_opt = (!state_2.is_empty()).then_some(state_2.as_str());
        let reg_date = npi_dates.get(&npi).map(String::as_str);
        let fields = [
            pg_text_copy_field(Some(&entry.location_key)),
            npi.to_string(),
            opt_str_field(entry.first_line.as_deref()),
            opt_str_field(entry.second_line.as_deref()),
            opt_str_field(postal),
            opt_str_field(entry.premise_key.as_deref()),
            opt_str_field(entry.address_key.as_deref()),
            pg_text_copy_field(Some(corrob_type)),
            entry.address_source_mask.to_string(),
            opt_str_field(entry.date_added.as_deref()),
            opt_str_field(state_opt),
            opt_str_field(entry.corrob_lat_text.as_deref()),
            opt_str_field(entry.corrob_lon_text.as_deref()),
            pg_text_copy_field(Some(&entry.address_precision)),
            opt_str_field(entry.entity_subtype.as_deref()),
            opt_str_field(reg_date),
        ];
        writeln!(writer, "{}", fields.join("\t"))?;
        emitted += 1;
    }
    writer.flush()?;
    Ok(emitted)
}

/// Emit `evidence_XX.tsv` sorted by `(location_key, source_id, source_record_id)` with dense IDs.
pub fn write_evidence_shard_tsv(
    path: &Path,
    raw_entries: &[RawBucketEntry],
    base_offset: i64,
    source_run_id: &str,
    node_id: Option<&str>,
) -> io::Result<usize> {
    let mut ordered: Vec<&RawBucketEntry> = raw_entries.iter().collect();
    ordered.sort_unstable_by(|a, b| {
        a.location_key
            .cmp(&b.location_key)
            .then_with(|| a.source_id.cmp(&b.source_id))
            .then_with(|| a.source_record_id.cmp(&b.source_record_id))
    });
    let file = File::create(path)?;
    let mut writer = BufWriter::with_capacity(512 * 1024, file);
    for (idx, entry) in ordered.iter().enumerate() {
        let evidence_id = base_offset + (idx as i64) + 1;
        let is_ptg = entry.address_source == "ptg";
        let ptg_part2 = if is_ptg {
            entry
                .source_record_id
                .split(':')
                .nth(1)
                .filter(|s| !s.is_empty())
        } else {
            None
        };
        let ptg_part3 = if is_ptg {
            entry
                .source_record_id
                .split(':')
                .nth(2)
                .filter(|s| !s.is_empty())
        } else {
            None
        };
        let ptg_plan = if entry.ptg_plan_array.len() == 1 {
            Some(entry.ptg_plan_array[0].as_str())
        } else {
            None
        };
        let fields = [
            evidence_id.to_string(),
            pg_text_copy_field(Some(&entry.location_key)),
            opt_str_field(entry.address_key.as_deref()),
            opt_str_field(entry.premise_key.as_deref()),
            pg_text_copy_field(Some(&entry.archive_identity_version)),
            pg_text_copy_field(Some(&entry.entity_type)),
            pg_text_copy_field(Some(&entry.entity_id)),
            opt_i64_field(entry.npi),
            r"\N".to_owned(), // tin
            entry.source_id.to_string(),
            pg_text_copy_field(Some(&entry.source_record_id)),
            pg_text_copy_field(Some(source_run_id)),
            opt_str_field(ptg_part3), // source_snapshot_id
            opt_str_field(node_id),
            r"\N".to_owned(), // plan_id
            r"\N".to_owned(), // network_id
            opt_str_field(ptg_plan),
            opt_str_field(ptg_part2), // ptg_source_key
            opt_str_field(ptg_part3), // ptg_snapshot_id
            r"\N".to_owned(),         // market_type
            entry.address_role_id.to_string(),
            entry.location_confidence_id.to_string(),
            pg_text_copy_field(Some(&entry.address_precision)),
            opt_str_field(entry.updated_at.as_deref()),
            opt_str_field(entry.updated_at.as_deref()),
            r"\N".to_owned(), // retired_at
        ];
        writeln!(writer, "{}", fields.join("\t"))?;
    }
    writer.flush()?;
    Ok(ordered.len())
}

/// Emit `archive_gaps.tsv` (10 columns matching `entity_address_archive_fill._gaps_sql`).
pub fn write_archive_gaps_tsv(path: &Path, gaps: &[ArchiveGapRecord]) -> io::Result<usize> {
    let file = File::create(path)?;
    let mut writer = BufWriter::with_capacity(256 * 1024, file);
    for gap in gaps {
        let fields = [
            pg_text_copy_field(Some(&gap.address_source)),
            opt_str_field(gap.first_line.as_deref()),
            opt_str_field(gap.second_line.as_deref()),
            opt_str_field(gap.city_name.as_deref()),
            opt_str_field(gap.state_name.as_deref()),
            opt_str_field(gap.postal_code.as_deref()),
            pg_text_copy_field(Some(&gap.country_code)),
            opt_str_field(gap.stored_key.as_deref()),
            pg_text_copy_field(Some(&gap.computed_key)),
            bool_field(gap.is_missing).to_owned(),
        ];
        writeln!(writer, "{}", fields.join("\t"))?;
    }
    writer.flush()?;
    Ok(gaps.len())
}
