#![recursion_limit = "512"]

mod assigned_stream;
mod cli;
mod compact_model;
mod compact_scan;
mod copy_paths;
mod copy_sinks;
mod finalizer_assignment;
mod json_stream;
mod manifest_merge;
mod manifest_sidecars;
mod ptg2_serving_binary_v3;
mod rate_wire;
mod runtime_env;
mod scanner_failure;
mod serving_v3_copy;
mod source_witness;
mod source_witness_spool;
mod tax_identity_sidecars;
mod v3_finalizer;
mod v4_factor_cache;

use runtime_env as env;
#[cfg(test)]
use runtime_env::{env_bool, env_usize, progress_interval, split_interval};

use assigned_stream::AssignedFixedRecordStream;
use cli::*;
use compact_model::*;
#[cfg(test)]
use compact_scan::*;
#[cfg(test)]
use copy_paths::*;
#[cfg(test)]
use copy_sinks::*;
#[cfg(test)]
use crossbeam_channel::{bounded, unbounded, Receiver, Sender};
use finalizer_assignment::{assign_v3_partition, preflight_owned_serving_inputs};
#[cfg(test)]
use flate2::read::ZlibDecoder;
use flate2::write::ZlibEncoder;
use flate2::Compression;
#[cfg(test)]
use json_stream::*;
use manifest_merge::*;
use manifest_sidecars::*;
#[cfg(not(test))]
use ptg2_scanner::config::{env_bool, env_usize, progress_interval, split_interval};
use ptg2_scanner::copy_format::pg_text_array_copy_field;
#[cfg(test)]
use ptg2_scanner::dedupe::{
    dedupe_summary_payload, provider_group_global_id_from_hash, ProviderIdentifierQuarantine,
    SharedDedupe,
};
#[cfg(test)]
use ptg2_scanner::hashing::{hash_i64_list, hash_string_list, make_checksum};
#[cfg(test)]
use ptg2_scanner::input::RapidgzipConfig;
use ptg2_scanner::manifest::GLOBAL_ID_BYTES;
#[cfg(test)]
use ptg2_scanner::manifest::{
    price_set_global_id_from_atom_ids, procedure_global_id,
    provider_set_global_id_from_group_hashes_and_network_names, GlobalId128, PriceAtomParts,
};
#[cfg(test)]
use ptg2_scanner::normalize::{
    normalize_code, normalize_tin_type, normalize_tin_value, strict_money_number_from_reader,
    strict_npi_list,
};
use ptg2_scanner::output::emit_json_record;
#[cfg(test)]
use ptg2_scanner::progress::{compressed_mib_per_second, ScannerSemanticProgress};
use ptg2_scanner::rate_schedule_observe::{
    rate_schedule_observe_memory_upper_bound_bytes, RateScheduleObserver, RateScheduleOccurrence,
};
#[cfg(test)]
use ptg2_scanner::tax_identity::{
    TaxIdentityObservation, TaxIdentityObservationV2, TaxIdentityState, TaxIdentityStateV2,
    TinTokenPolicy,
};
use ptg2_scanner::v3_dense::{DenseIdentityMap, DenseIdentityValue};
use ptg2_scanner::v3_runs::{
    external_sort_provider_code_pairs, external_sort_provider_identities,
    read_code_dictionary_exact, source_key_bits, source_key_bytes, write_audit_candidate_file,
    MultiFileSortStats, NaturalLeanCode, ScratchDurability, ScratchSyncStats,
    TaggedServingRunCodec, AUDIT_CANDIDATE_FORMAT, AUDIT_CANDIDATE_FORMAT_VERSION,
    AUDIT_CANDIDATE_MAX_RECORDS, AUDIT_CANDIDATE_RECORD_BYTES, AUDIT_CANDIDATE_SELECTION,
    CODE_DICTIONARY_FORMAT, CODE_DICTIONARY_FORMAT_VERSION, PROVIDER_CODE_PAIR_RECORD_BYTES,
    PROVIDER_IDENTITY_RECORD_BYTES, SERVING_RUN_FORMAT, SERVING_RUN_FORMAT_VERSION,
    SERVING_RUN_RECORD_BYTES,
};
#[cfg(test)]
use ptg2_scanner::v3_runs::{
    natural_lean_code_identity, partition_for_record, read_code_dictionary,
    tagged_serving_run_record_bytes, NaturalLeanCodeFields, ServingRunPartitionWriter,
    ServingRunRecord, COVERAGE_SCOPE_ID_BYTES,
};
#[cfg(test)]
use rate_wire::*;
use rayon::prelude::*;
use scanner_failure::{lock_mutex, scanner_failure_code};
use serde::Deserialize;
#[cfg(test)]
use serde_json::value::RawValue;
use serde_json::{json, Map, Value};
use serving_v3_copy::*;
use sha2::{Digest, Sha256};
use source_witness::{
    validate_provider_source_record_size, RateOccurrenceWitnessInput, SourceWitnessCollector,
    SourceWitnessCoordinate, PROVIDER_SOURCE_RECORD_MAX_BYTES,
};
use source_witness_spool::ProviderSourceLocator;
#[cfg(test)]
use std::any::Any;
use std::collections::{BTreeMap, BinaryHeap, HashMap, HashSet};
use std::fs::{File, OpenOptions};
#[cfg(test)]
use std::io::Cursor;
use std::io::{self, BufRead, BufReader, BufWriter, Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
#[cfg(test)]
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;
#[cfg(test)]
use std::time::Duration;
use std::time::Instant;
#[cfg(test)]
use struson::reader::JsonStreamReader;
#[cfg(test)]
use tax_identity_sidecars::*;
use v3_finalizer::*;
#[cfg(test)]
use v4_factor_cache::*;

#[cfg(test)]
fn queue_pressure_incremented(before: u64, after: u64) -> bool {
    after == before + 1
}

#[cfg(test)]
#[path = "../tests/unit/bounded_queue_pressure.rs"]
mod bounded_queue_pressure;

fn main() {
    if let Err(error) = run_cli() {
        let payload = json!({
            "code": scanner_failure_code(&error),
            "kind": format!("{:?}", error.kind()),
            "message": error.to_string(),
        });
        eprintln!("PTG2_SCANNER_ERROR\t{payload}");
        std::process::exit(1);
    }
}

#[cfg(test)]
mod main_test_suite;
