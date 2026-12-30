//! Streaming hospital machine-readable-file parser for CMS V2 and V3 contracts.

use crate::copy_format::{pg_text_array_field, write_copy_text_fields};
use crate::input::{open_full_scan_reader, RapidgzipConfig};
use crate::normalize::{canonical_decimal_text, compare_canonical_decimal_text};
use csv::{ReaderBuilder, StringRecord};
use serde::de::{Error as _, SeqAccess, Visitor};
use serde::{Deserialize, Serialize};
use serde_json::Number;
use sha2::{Digest, Sha256};
use std::cell::Cell;
use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use std::fs::{self, File, OpenOptions};
use std::io::{self, BufRead, BufReader, BufWriter, Read, Write};
use std::marker::PhantomData;
use std::path::{Path, PathBuf};
use std::sync::{
    atomic::{AtomicU64, Ordering},
    Arc,
};
use struson::reader::{JsonReader, JsonStreamReader, ValueType};

mod csv_column_types;
mod csv_columns;
mod csv_headers;
mod csv_metadata_address;
mod csv_rows;
mod csv_stream;
mod import_and_values;
mod json_and_csv_types;
mod json_code_budget;
mod json_modifier;
mod json_value_types;
mod packed_output;
mod payer_validation;
mod profile_contract;
mod resource_limits;
mod rows_and_metadata;
mod schema_and_output;
mod validation_and_json_types;
mod zip_input;

pub use import_and_values::{run_hospital_mrf_cli, CopyArtifactSummary, HospitalMrfSummary};
pub use profile_contract::HOSPITAL_MRF_SCHEMA_VERSION;
pub use schema_and_output::{
    CHARGE_COPY_COLUMNS, CODE_COPY_COLUMNS, CONTRACT_PROVISION_COPY_COLUMNS,
    HOSPITAL_MRF_SCHEMA_REVISION, LICENSE_COPY_COLUMNS, LOCATION_COPY_COLUMNS,
    MODIFIER_COPY_COLUMNS, MODIFIER_PAYER_COPY_COLUMNS, MRF_COPY_COLUMNS, NPI_COPY_COLUMNS,
    PAYER_CHARGE_COPY_COLUMNS, SERVICE_COPY_COLUMNS,
};

use csv_column_types::*;
use csv_columns::*;
use csv_headers::*;
use csv_metadata_address::*;
use csv_rows::*;
use csv_stream::*;
use import_and_values::*;
use json_and_csv_types::*;
use json_code_budget::*;
use json_modifier::*;
use json_value_types::*;
use packed_output::*;
use payer_validation::*;
use profile_contract::*;
use resource_limits::*;
use rows_and_metadata::*;
use schema_and_output::*;
use validation_and_json_types::*;
use zip_input::*;

fn invalid(message: impl Into<String>) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, message.into())
}

fn to_io_error(error: impl std::fmt::Display) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, error.to_string())
}

#[cfg(test)]
mod tests_charge_free_payers;
#[cfg(test)]
mod tests_csv_compatibility;
#[cfg(test)]
mod tests_csv_tolerances;
#[cfg(test)]
mod tests_duplicate_wide;
#[cfg(test)]
mod tests_historical_csv;
#[cfg(test)]
mod tests_import;
#[cfg(test)]
mod tests_limits;
#[cfg(test)]
mod tests_metadata_address;
#[cfg(test)]
mod tests_missing_plan;
#[cfg(test)]
mod tests_optional_methodology;
#[cfg(test)]
mod tests_packed;
#[cfg(test)]
mod tests_producer_declared_versions;
#[cfg(test)]
mod tests_producer_tolerances;
#[cfg(test)]
mod tests_profile_compatibility;
#[cfg(test)]
mod tests_rate_term;
#[cfg(test)]
mod tests_support;
#[cfg(test)]
mod tests_tall_notes;
#[cfg(test)]
mod tests_validation;
#[cfg(test)]
mod validation_and_json_types_tail_tests;
