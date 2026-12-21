# Licensed under the HealthPorta Non-Commercial License (see LICENSE).

"""Store and atomic publication policy for Texas Medical Board (TMB) profiles."""

from __future__ import annotations

import re

from sqlalchemy import select, text

from process import provider_profile_source_store as shared
from process.provider_profile_source_completion import SourceProfileCompletion
from process.provider_profile_source_store import ProfileSourcePolicy, SourceProfileStore
from process.texas_profile_rows import AGENCY, COVERAGE_SCOPE, ROSTER_URL, SCHEMA_VERSION, SOURCE_KEY

IMPORTER = "texas-tmb-profile"
CATEGORIES = ("licenses", "locations", "regulatory_actions")


def _is_sha256(value: object) -> bool:
    return isinstance(value, str) and re.fullmatch(r"[a-f0-9]{64}", value) is not None


class TexasProfileStore(SourceProfileStore):
    """Validate retained Texas TMB profiles and facts before atomic publication."""

    def _manifest(self, run_by_field):
        manifest = run_by_field.get("source_manifest")
        required_keys = {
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
        if not isinstance(manifest, dict) or not required_keys <= set(manifest):
            raise ValueError("texas_profile_manifest_invalid")
        if manifest["categories"] != list(CATEGORIES):
            raise ValueError("texas_profile_categories_invalid")
        if (
            not _is_sha256(manifest["snapshot_sha256"])
            or not _is_sha256(manifest["cohort_sha256"])
            or type(manifest["snapshot_row_count"]) is not int
            or manifest["snapshot_row_count"] < 0
            or type(manifest["full_cohort_licenses"]) is not int
            or manifest["full_cohort_licenses"] < 0
            or type(manifest["requested_licenses"]) is not int
            or manifest["requested_licenses"] < 0
        ):
            raise ValueError("texas_profile_manifest_counts_invalid")
        if not isinstance(manifest["control_run_id"], str) or not manifest["control_run_id"].strip():
            raise ValueError("texas_profile_managed_run_required")
        if manifest["expected_current_run_id"] is not None:
            self._run_id(manifest["expected_current_run_id"])
        expected_source_by_field = {
            "source_key": SOURCE_KEY,
            "source_kind": "state_regulator",
            "jurisdiction": "TX",
            "agency": AGENCY,
            "source_url": ROSTER_URL,
            "coverage_scope": COVERAGE_SCOPE,
            "registry_generation": manifest["snapshot_sha256"],
        }
        if manifest["source"] != expected_source_by_field:
            raise ValueError("texas_profile_manifest_source_invalid")
        return manifest

    async def retained_counts(self, run_id):
        """Compare stored Texas records and facts against manifest expectations."""
        counts = await super().retained_counts(run_id)
        source_table = self._table(shared.ProviderProfileSourceRecord)
        artifacts = self._table(shared.ProviderProfileArtifact)
        runs = self._table(shared.ProviderProfileImportRun)
        count_row = await shared.db.first(
            text(f"""
            SELECT count(*) - count(DISTINCT r.license_number) AS duplicate_licenses,
              count(*) FILTER (WHERE a.artifact_id IS NULL OR a.run_id IS DISTINCT FROM r.run_id
                OR a.source_key IS DISTINCT FROM r.source_key
                OR r.license_number !~ '^[A-Z0-9]{{3,16}}$'
                OR r.source_record_key IS DISTINCT FROM 'texas-tmb:' || r.license_number
                OR r.match_evidence->'registry_binding'->>'status' IS DISTINCT FROM r.match_status
                OR r.match_evidence->'registry_binding'->>'snapshot_sha256'
                    IS DISTINCT FROM source_run.source_manifest->>'snapshot_sha256') AS invalid_bundle_records
              FROM {source_table} r
              LEFT JOIN {artifacts} a ON a.artifact_id = r.artifact_id
              LEFT JOIN {runs} source_run ON source_run.run_id = r.run_id
             WHERE r.run_id = :run_id
            """),
            run_id=run_id,
        )
        artifact_rows = await shared.db.all(
            select(shared.ProviderProfileArtifact.__table__).where(
                shared.ProviderProfileArtifact.__table__.c.run_id == run_id
            )
        )
        invalid_artifacts = 0 if len(artifact_rows) == 1 else 1
        return {
            **counts,
            **{key: int(val or 0) for key, val in count_row._mapping.items()},
            "invalid_bundle_artifacts": invalid_artifacts,
        }

    def _completion_metrics(self, run_by_field, metrics, counts_by_field):
        manifest = self._manifest(run_by_field)
        if not isinstance(metrics, dict) or metrics.get("acquisition_complete") is not True:
            raise RuntimeError("texas_profile_acquisition_incomplete")
        if (
            type(metrics.get("responses")) is not int
            or metrics["responses"] != counts_by_field["retained_source_records"]
            or counts_by_field["retained_facts"] != metrics.get("facts")
        ):
            raise RuntimeError("texas_profile_retained_count_mismatch")
        if any(
            counts_by_field[key]
            for key in (
                "invalid_source_records",
                "invalid_facts",
                "foreign_artifacts",
                "invalid_bundle_artifacts",
                "invalid_bundle_records",
                "duplicate_licenses",
            )
        ):
            raise RuntimeError("texas_profile_retained_integrity_invalid")
        return {
            **metrics,
            **counts_by_field,
            "requested_licenses": manifest["requested_licenses"],
            "full_cohort_licenses": manifest["full_cohort_licenses"],
        }

    def _publication_volume(self, metrics, incumbent_metrics):
        # Complete Texas active physician + PIT roster has ~124,000 active licenses.
        if metrics["retained_source_records"] < 80_000 or metrics["matched_public_providers"] <= 0:
            raise RuntimeError("texas_profile_first_publication_too_small")
        if incumbent_metrics is not None:
            for key in ("retained_source_records", "matched_public_providers", "received_profiles"):
                if metrics[key] * 5 < incumbent_metrics[key] * 4:
                    raise RuntimeError("texas_profile_publication_volume_drop:" + key)


store = TexasProfileStore(
    ProfileSourcePolicy(
        source_key=SOURCE_KEY,
        schema_version=SCHEMA_VERSION,
        jurisdiction="TX",
        categories=CATEGORIES,
        error_prefix="texas_profile",
        received_profile_sql="""normalized_payload->>'visibility' = 'public'
        AND json_typeof(raw_payload->'roster_occurrences') = 'array'
        AND json_array_length(raw_payload->'roster_occurrences') > 0""",
        guarded_public_sql="f.category = 'licenses' AND f.fact_type = 'state_licensure_record'",
        invalid_fact_sql="""(
            (f.category = 'licenses' AND f.fact_type = 'state_licensure_record'
                AND f.sensitive IS FALSE AND f.public_default IS TRUE)
            OR (f.category = 'locations' AND f.fact_type = 'provider_address'
                AND f.sensitive IS FALSE AND f.public_default IS TRUE)
            OR (f.category = 'regulatory_actions' AND f.fact_type = 'disciplinary_action'
                AND f.sensitive IS TRUE AND f.public_default IS FALSE)
        ) IS DISTINCT FROM TRUE
        OR f.source_json->>'run_id' IS DISTINCT FROM f.run_id
        OR f.source_json->>'agency' IS DISTINCT FROM 'Texas Medical Board'
        OR f.source_json->>'jurisdiction' IS DISTINCT FROM 'TX'""",
    )
)
completion = SourceProfileCompletion(store, IMPORTER)
