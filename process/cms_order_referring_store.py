# Licensed under the HealthPorta Non-Commercial License (see LICENSE).

"""Store validation and atomic publication policy for CMS Order and Referring profiles."""

from __future__ import annotations

import re

from sqlalchemy import text

from process import provider_profile_source_store as shared
from process.cms_order_referring_rows import (
    AGENCY,
    CATEGORIES,
    COVERAGE_SCOPE,
    ERROR_PREFIX,
    FACT_TYPE,
    IMPORTER,
    JURISDICTION,
    SCHEMA_VERSION,
    SOURCE_KEY,
    SOURCE_KIND,
)
from process.provider_profile_source_completion import SourceProfileCompletion
from process.provider_profile_source_store import ProfileSourcePolicy, SourceProfileStore

MIN_FIRST_PUBLISH_RECORDS = 1_000_000
_SHA256_RE = re.compile(r"[a-f0-9]{64}")
_REQUIRED_MANIFEST_KEYS = frozenset(
    {
        "control_run_id",
        "expected_current_run_id",
        "max_providers",
        "resume_from",
        "categories",
        "snapshot_sha256",
        "snapshot_row_count",
        "cohort_sha256",
        "full_cohort_licenses",
        "requested_licenses",
        "source",
    }
)
_INTEGRITY_KEYS = (
    "invalid_source_records",
    "invalid_facts",
    "foreign_artifacts",
    "invalid_bundle_artifacts",
    "invalid_bundle_records",
    "duplicate_npis",
)


def _is_sha256(candidate: object) -> bool:
    return isinstance(candidate, str) and _SHA256_RE.fullmatch(candidate) is not None


def _sql_literal(text_value: str) -> str:
    return "'" + text_value.replace("'", "''") + "'"


class CmsOrderReferringStore(SourceProfileStore):
    """Validate retained CMS Order and Referring records and facts before atomic publication."""

    def _manifest(self, run_by_field):
        manifest = run_by_field.get("source_manifest")
        if not isinstance(manifest, dict) or not _REQUIRED_MANIFEST_KEYS <= set(manifest):
            raise ValueError(f"{ERROR_PREFIX}_manifest_invalid")
        if manifest["categories"] != list(CATEGORIES):
            raise ValueError(f"{ERROR_PREFIX}_categories_invalid")
        if (
            not _is_sha256(manifest["snapshot_sha256"])
            or not _is_sha256(manifest["cohort_sha256"])
            or type(manifest["snapshot_row_count"]) is not int
            or manifest["snapshot_row_count"] <= 0
            or type(manifest["full_cohort_licenses"]) is not int
            or manifest["full_cohort_licenses"] <= 0
            or type(manifest["requested_licenses"]) is not int
            or manifest["requested_licenses"] <= 0
        ):
            raise ValueError(f"{ERROR_PREFIX}_manifest_counts_invalid")
        limit = manifest["max_providers"]
        if limit is not None and (type(limit) is not int or limit <= 0):
            raise ValueError(f"{ERROR_PREFIX}_limit_invalid")
        expected_requested = (
            min(limit, manifest["full_cohort_licenses"]) if limit is not None else manifest["full_cohort_licenses"]
        )
        if manifest["requested_licenses"] != expected_requested:
            raise ValueError(f"{ERROR_PREFIX}_manifest_scope_invalid")
        if not isinstance(manifest["control_run_id"], str) or not manifest["control_run_id"].strip():
            raise ValueError(f"{ERROR_PREFIX}_managed_run_required")
        if manifest["expected_current_run_id"] is not None:
            self._run_id(manifest["expected_current_run_id"])
        descriptor = manifest["source"]
        if (
            not isinstance(descriptor, dict)
            or descriptor.get("source_key") != SOURCE_KEY
            or descriptor.get("source_kind") != SOURCE_KIND
            or descriptor.get("jurisdiction") != JURISDICTION
            or descriptor.get("agency") != AGENCY
            or descriptor.get("coverage_scope") != COVERAGE_SCOPE
            or descriptor.get("registry_generation") != manifest["snapshot_sha256"]
        ):
            raise ValueError(f"{ERROR_PREFIX}_manifest_source_invalid")
        return manifest

    def _source_counts_cte_sql(self, source_records: str, artifacts: str, runs: str) -> str:
        source_prefix_sql = _sql_literal(f"{SOURCE_KEY}:")
        return f"""
            SELECT r.run_id,
                   count(*) AS retained_source_records,
                   count(*) FILTER (WHERE {self.policy.received_profile_sql}) AS received_profiles,
                   count(*) FILTER (WHERE r.source_key <> :source_key
                         OR r.normalized_payload->>'schema_version' IS DISTINCT FROM :schema_version) AS invalid_source_records,
                   count(*) - count(DISTINCT r.matched_npi) AS duplicate_npis,
                   count(*) FILTER (WHERE a.artifact_id IS NULL OR a.run_id IS DISTINCT FROM r.run_id
                         OR a.source_key IS DISTINCT FROM r.source_key
                         OR r.matched_npi IS NULL
                         OR r.match_status IS DISTINCT FROM 'deterministic'
                         OR r.license_number !~ '^[12][0-9]{{9}}$'
                         OR r.source_record_key IS DISTINCT FROM {source_prefix_sql} || r.license_number
                         OR r.match_evidence->>'snapshot_sha256'
                             IS DISTINCT FROM source_run.source_manifest->>'snapshot_sha256') AS invalid_bundle_records
              FROM {source_records} r
              LEFT JOIN {artifacts} a ON a.artifact_id = r.artifact_id
              LEFT JOIN {runs} source_run ON source_run.run_id = r.run_id
             WHERE r.run_id = ANY(CAST(:run_ids AS text[]))
             GROUP BY r.run_id
        """

    def _fact_counts_cte_sql(self, facts: str, source_records: str, runs: str) -> str:
        return f"""
            SELECT f.run_id, count(*) AS retained_facts,
                   count(DISTINCT f.npi) FILTER (WHERE r.run_id = f.run_id AND r.source_key = :source_key
                       AND r.match_status = 'deterministic' AND r.matched_npi = f.npi
                       AND r.normalized_payload->>'visibility' = 'public'
                       AND NOT f.sensitive AND f.public_default AND f.availability = 'available') AS all_public_providers,
                   count(DISTINCT f.npi) FILTER (WHERE r.run_id = f.run_id AND r.source_key = :source_key
                       AND r.match_status = 'deterministic' AND r.matched_npi = f.npi
                       AND r.normalized_payload->>'visibility' = 'public'
                       AND ({self.policy.guarded_public_sql})
                       AND NOT f.sensitive AND f.public_default AND f.availability = 'available') AS matched_public_providers,
                   count(*) FILTER (WHERE r.record_id IS NULL OR r.run_id IS DISTINCT FROM f.run_id
                        OR r.source_key <> :source_key
                        OR (source_run.source_manifest::jsonb->'categories' ? f.category) IS DISTINCT FROM TRUE
                        OR f.source_json->>'source_key' IS DISTINCT FROM :source_key
                        OR f.source_json->>'schema_version' IS DISTINCT FROM :schema_version
                        OR f.source_json->>'source_record_id' IS DISTINCT FROM f.source_record_id
                        OR f.npi IS DISTINCT FROM r.matched_npi
                        OR r.normalized_payload->>'visibility' IS DISTINCT FROM 'public'
                        OR (f.npi IS NOT NULL AND r.match_status <> 'deterministic')
                        OR ({self.policy.invalid_fact_sql})) AS invalid_facts
              FROM {facts} f LEFT JOIN {source_records} r ON r.record_id = f.source_record_id
              LEFT JOIN {runs} source_run ON source_run.run_id = f.run_id
             WHERE f.run_id = ANY(CAST(:run_ids AS text[])) GROUP BY f.run_id
        """

    def _retained_counts_statement(self, schema):
        """Fold CMS bundle, artifact, and duplicate-NPI checks into the single base aggregate scan."""
        source_records = self._table(shared.ProviderProfileSourceRecord, schema=schema)
        facts = self._table(shared.ProviderProfileFact, schema=schema)
        artifacts = self._table(shared.ProviderProfileArtifact, schema=schema)
        runs = self._table(shared.ProviderProfileImportRun, schema=schema)
        source_counts_sql = self._source_counts_cte_sql(source_records, artifacts, runs)
        fact_counts_sql = self._fact_counts_cte_sql(facts, source_records, runs)
        return text(f"""
            WITH source_counts AS ({source_counts_sql}),
                 fact_counts AS ({fact_counts_sql}),
                 artifact_counts AS (
                     SELECT run_id,
                            count(*) FILTER (WHERE source_key <> :source_key) AS foreign_artifacts,
                            count(*) FILTER (WHERE source_key = :source_key) AS valid_artifacts
                       FROM {artifacts}
                      WHERE run_id = ANY(CAST(:run_ids AS text[]))
                      GROUP BY run_id
                 )
            SELECT requested.run_id, source_counts.retained_source_records, source_counts.received_profiles,
                   source_counts.invalid_source_records, source_counts.duplicate_npis,
                   source_counts.invalid_bundle_records, fact_counts.retained_facts,
                   fact_counts.matched_public_providers,
                   fact_counts.all_public_providers - fact_counts.matched_public_providers AS portfolio_only_public_providers,
                   fact_counts.invalid_facts, artifact_counts.foreign_artifacts,
                   CASE WHEN COALESCE(artifact_counts.valid_artifacts, 0) = 1 THEN 0 ELSE 1 END AS invalid_bundle_artifacts
              FROM unnest(CAST(:run_ids AS text[])) AS requested(run_id)
              LEFT JOIN source_counts USING (run_id) LEFT JOIN fact_counts USING (run_id)
              LEFT JOIN artifact_counts USING (run_id)
        """)

    def _completion_metrics(self, run_by_field, metrics, counts_by_field):
        manifest = self._manifest(run_by_field)
        if not isinstance(metrics, dict) or metrics.get("acquisition_complete") is not True:
            raise RuntimeError(f"{ERROR_PREFIX}_acquisition_incomplete")
        if (
            type(metrics.get("responses")) is not int
            or metrics["responses"] != manifest["requested_licenses"]
            or metrics["responses"] != counts_by_field["retained_source_records"]
            or counts_by_field["retained_facts"] != metrics.get("facts")
        ):
            raise RuntimeError(f"{ERROR_PREFIX}_retained_count_mismatch")
        if any(counts_by_field[key] for key in _INTEGRITY_KEYS):
            raise RuntimeError(f"{ERROR_PREFIX}_retained_integrity_invalid")
        return {
            **metrics,
            **counts_by_field,
            "requested_licenses": manifest["requested_licenses"],
            "full_cohort_licenses": manifest["full_cohort_licenses"],
        }

    def _publication_volume(self, metrics, incumbent_metrics):
        if metrics["retained_source_records"] < MIN_FIRST_PUBLISH_RECORDS or metrics["matched_public_providers"] <= 0:
            raise RuntimeError(f"{ERROR_PREFIX}_first_publication_too_small")
        if incumbent_metrics is not None:
            for key in ("retained_source_records", "matched_public_providers", "received_profiles"):
                if metrics[key] * 5 < incumbent_metrics[key] * 4:
                    raise RuntimeError(f"{ERROR_PREFIX}_publication_volume_drop:{key}")


_INVALID_FACT_SQL = (
    f"(f.category = '{CATEGORIES[0]}' AND f.fact_type = '{FACT_TYPE}' "
    "AND f.sensitive IS FALSE AND f.public_default IS TRUE) IS DISTINCT FROM TRUE "
    "OR f.source_json->>'run_id' IS DISTINCT FROM f.run_id "
    f"OR f.source_json->>'agency' IS DISTINCT FROM {_sql_literal(AGENCY)} "
    f"OR f.source_json->>'jurisdiction' IS DISTINCT FROM {_sql_literal(JURISDICTION)}"
)

_POLICY = ProfileSourcePolicy(
    source_key=SOURCE_KEY,
    schema_version=SCHEMA_VERSION,
    jurisdiction=JURISDICTION,
    categories=CATEGORIES,
    error_prefix=ERROR_PREFIX,
    received_profile_sql=(
        "r.normalized_payload->>'visibility' = 'public' "
        "AND json_typeof(r.raw_payload->'rows') = 'array' "
        "AND json_array_length(r.raw_payload->'rows') > 0"
    ),
    guarded_public_sql=f"f.category = '{CATEGORIES[0]}' AND f.fact_type = '{FACT_TYPE}'",
    invalid_fact_sql=_INVALID_FACT_SQL,
    source_kind=SOURCE_KIND,
)

store = CmsOrderReferringStore(_POLICY)
completion = SourceProfileCompletion(store, IMPORTER)
