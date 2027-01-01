mod assigned_runs;
mod audit;
mod code_dictionary;
mod codec;
mod fixed_sort;
mod lexicographic;
mod partition_sort;
mod partition_writer;
mod scratch;
#[cfg(test)]
mod tests;

pub use assigned_runs::{
    AssignedServingRunBuilder, AssignedServingRunMerger, AssignedServingRunSet,
};
pub use audit::{
    read_audit_candidate_file, write_audit_candidate_file, AuditCandidateFileSummary,
    AuditCandidateRecord, AuditCandidateSelector, AUDIT_CANDIDATE_FORMAT,
    AUDIT_CANDIDATE_FORMAT_VERSION, AUDIT_CANDIDATE_MAX_RECORDS, AUDIT_CANDIDATE_RECORD_BYTES,
    AUDIT_CANDIDATE_SELECTION,
};
pub use code_dictionary::{
    natural_lean_code_identity, parse_coverage_scope_id, read_code_dictionary,
    read_code_dictionary_exact, CodeDictionaryFile, NaturalLeanCode, NaturalLeanCodeFields,
    PreparedNaturalLeanCode, CODE_DICTIONARY_FORMAT, CODE_DICTIONARY_FORMAT_VERSION,
    CODE_IDENTITY_VERSION, COVERAGE_SCOPE_ID_BYTES,
};
pub use codec::{
    partition_for_code_id, partition_for_record, source_key_bits, source_key_bytes,
    tagged_serving_run_record_bytes, validate_partition_count, ServingRunRecord,
    TaggedServingRunCodec, TaggedServingRunRecord, SERVING_RUN_FORMAT, SERVING_RUN_FORMAT_VERSION,
    SERVING_RUN_RECORD_BYTES,
};
pub use fixed_sort::{
    external_sort_assigned_serving_records, external_sort_dense_ids,
    external_sort_provider_code_pairs, external_sort_provider_identities,
    merge_sorted_provider_identities, AssignedServingRecord, DenseIdRecord, ProviderIdentityRecord,
    ASSIGNED_SERVING_RECORD_BYTES, DENSE_ID_RECORD_BYTES, PROVIDER_CODE_PAIR_RECORD_BYTES,
    PROVIDER_IDENTITY_RECORD_BYTES,
};
pub use lexicographic::external_sort_lexicographic_records;
pub use partition_sort::{
    external_sort_dedupe_partition, external_sort_dedupe_partition_files,
    external_sort_partition_files, external_sort_tagged_partition_files,
};
pub use partition_writer::{PartitionFile, ServingRunOutput, ServingRunPartitionWriter};
pub use scratch::{ExternalSortStats, MultiFileSortStats, ScratchDurability, ScratchSyncStats};
