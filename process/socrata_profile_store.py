# Licensed under the HealthPorta Non-Commercial License (see LICENSE).

"""Shared store validation and atomic publication policy for Socrata state board profiles."""

from __future__ import annotations

import re
from dataclasses import dataclass

from sqlalchemy import select, text

from process import provider_profile_source_store as shared
from process.provider_profile_source_completion import SourceProfileCompletion
from process.provider_profile_source_store import ProfileSourcePolicy, SourceProfileStore

_SHA256_RE = re.compile(r"[a-f0-9]{64}")
_SQL_IDENT_TOKEN_RE = re.compile(r"[A-Za-z0-9_-]+")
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
    "duplicate_licenses",
)


@dataclass(frozen=True)
class SocrataFactRule:
    """Allowed (category, fact_type, sensitive, public_default) tuple for one state profile source."""

    category: str
    fact_type: str
    sensitive: bool
    public_default: bool


@dataclass(frozen=True)
class SocrataStoreConfig:
    """Immutable publication and integrity configuration for one Socrata state board source."""

    importer: str
    source_key: str
    schema_version: str
    jurisdiction: str
    agency: str
    roster_url: str
    coverage_scope: str
    error_prefix: str
    categories: tuple[str, ...]
    fact_rules: tuple[SocrataFactRule, ...]
    license_sql_pattern: str
    min_first_publish_records: int
    received_profile_sql: str | None = None
    guarded_public_sql: str = "f.category = 'licenses' AND f.fact_type = 'state_licensure_record'"


def _is_sha256(candidate: object) -> bool:
    return isinstance(candidate, str) and _SHA256_RE.fullmatch(candidate) is not None


def _sql_literal(text_value: str) -> str:
    if ":" not in text_value:
        return "'" + text_value.replace("'", "''") + "'"
    segments = ["'" + part.replace("'", "''") + "'" for part in text_value.split(":")]
    return "(" + " || chr(58) || ".join(segments) + ")"


def _build_invalid_fact_sql(config: SocrataStoreConfig) -> str:
    clauses = []
    for rule in config.fact_rules:
        if not _SQL_IDENT_TOKEN_RE.fullmatch(rule.category) or not _SQL_IDENT_TOKEN_RE.fullmatch(rule.fact_type):
            raise ValueError("socrata_fact_rule_invalid")
        sensitive_sql = "TRUE" if rule.sensitive else "FALSE"
        public_sql = "TRUE" if rule.public_default else "FALSE"
        clauses.append(
            f"(f.category = '{rule.category}' AND f.fact_type = '{rule.fact_type}' "
            f"AND f.sensitive IS {sensitive_sql} AND f.public_default IS {public_sql})"
        )
    allowed_expr = " OR ".join(clauses)
    agency_sql = _sql_literal(config.agency)
    jurisdiction_sql = _sql_literal(config.jurisdiction)
    return (
        f"({allowed_expr}) IS DISTINCT FROM TRUE "
        "OR f.source_json->>'run_id' IS DISTINCT FROM f.run_id "
        f"OR f.source_json->>'agency' IS DISTINCT FROM {agency_sql} "
        f"OR f.source_json->>'jurisdiction' IS DISTINCT FROM {jurisdiction_sql}"
    )


class SocrataProfileStore(SourceProfileStore):
    """Validate retained Socrata state-board records and facts before atomic publication."""

    def __init__(self, policy: ProfileSourcePolicy, config: SocrataStoreConfig) -> None:
        """Bind one immutable Socrata store configuration to the shared profile store."""
        super().__init__(policy)
        self._config = config

    def _manifest(self, run_by_field):
        prefix = self._config.error_prefix
        manifest = run_by_field.get("source_manifest")
        if not isinstance(manifest, dict) or not _REQUIRED_MANIFEST_KEYS <= set(manifest):
            raise ValueError(f"{prefix}_manifest_invalid")
        if manifest["categories"] != list(self._config.categories):
            raise ValueError(f"{prefix}_categories_invalid")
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
            raise ValueError(f"{prefix}_manifest_counts_invalid")
        if not isinstance(manifest["control_run_id"], str) or not manifest["control_run_id"].strip():
            raise ValueError(f"{prefix}_managed_run_required")
        if manifest["expected_current_run_id"] is not None:
            self._run_id(manifest["expected_current_run_id"])
        if manifest["resume_from"] is not None:
            self._run_id(manifest["resume_from"])
        expected_source_by_field = {
            "source_key": self._config.source_key,
            "source_kind": "state_regulator",
            "jurisdiction": self._config.jurisdiction,
            "agency": self._config.agency,
            "source_url": self._config.roster_url,
            "coverage_scope": self._config.coverage_scope,
            "registry_generation": manifest["snapshot_sha256"],
        }
        if manifest["source"] != expected_source_by_field:
            raise ValueError(f"{prefix}_manifest_source_invalid")
        return manifest

    def _bundle_counts_statement(self):
        """Build the parameterized SQL statement validating retained bundle records."""
        source_table = self._table(shared.ProviderProfileSourceRecord)
        artifacts_table = self._table(shared.ProviderProfileArtifact)
        runs_table = self._table(shared.ProviderProfileImportRun)
        return text(f"""
            SELECT count(*) - count(DISTINCT r.license_number) AS duplicate_licenses,
              count(*) FILTER (WHERE a.artifact_id IS NULL OR a.run_id IS DISTINCT FROM r.run_id
                OR a.source_key IS DISTINCT FROM r.source_key
                OR r.license_number !~ CAST(:license_pattern AS text)
                OR r.source_record_key IS DISTINCT FROM CAST(:source_record_prefix AS text) || r.license_number
                OR r.match_evidence->'registry_binding'->>'status' IS DISTINCT FROM r.match_status
                OR r.match_evidence->'registry_binding'->>'snapshot_sha256'
                    IS DISTINCT FROM source_run.source_manifest->>'snapshot_sha256') AS invalid_bundle_records
              FROM {source_table} r
              LEFT JOIN {artifacts_table} a ON a.artifact_id = r.artifact_id
              LEFT JOIN {runs_table} source_run ON source_run.run_id = r.run_id
             WHERE r.run_id = :run_id
            """)

    async def retained_counts(self, run_id):
        """Compare stored Socrata records and facts against manifest expectations."""
        counts_by_metric = await super().retained_counts(run_id)
        count_row = await shared.db.first(
            self._bundle_counts_statement(),
            run_id=run_id,
            license_pattern=self._config.license_sql_pattern,
            source_record_prefix=f"{self._config.source_key}:",
        )
        artifact_rows = await shared.db.all(
            select(shared.ProviderProfileArtifact.__table__).where(
                shared.ProviderProfileArtifact.__table__.c.run_id == run_id
            )
        )
        invalid_artifacts = 0 if len(artifact_rows) == 1 else 1
        return {
            **counts_by_metric,
            **{key: int(val or 0) for key, val in count_row._mapping.items()},
            "invalid_bundle_artifacts": invalid_artifacts,
        }

    def _completion_metrics(self, run_by_field, metrics, counts_by_field):
        prefix = self._config.error_prefix
        manifest = self._manifest(run_by_field)
        if not isinstance(metrics, dict) or metrics.get("acquisition_complete") is not True:
            raise RuntimeError(f"{prefix}_acquisition_incomplete")
        if (
            type(metrics.get("responses")) is not int
            or metrics["responses"] != manifest["requested_licenses"]
            or metrics["responses"] != counts_by_field["retained_source_records"]
            or counts_by_field["retained_facts"] != metrics.get("facts")
        ):
            raise RuntimeError(f"{prefix}_retained_count_mismatch")
        if any(counts_by_field[key] for key in _INTEGRITY_KEYS):
            raise RuntimeError(f"{prefix}_retained_integrity_invalid")
        return {
            **metrics,
            **counts_by_field,
            "requested_licenses": manifest["requested_licenses"],
            "full_cohort_licenses": manifest["full_cohort_licenses"],
        }

    def _publication_volume(self, metrics, incumbent_metrics):
        prefix = self._config.error_prefix
        if (
            metrics["retained_source_records"] < self._config.min_first_publish_records
            or metrics["matched_public_providers"] <= 0
        ):
            raise RuntimeError(f"{prefix}_first_publication_too_small")
        if incumbent_metrics is not None:
            for key in ("retained_source_records", "matched_public_providers", "received_profiles"):
                if metrics[key] * 5 < incumbent_metrics[key] * 4:
                    raise RuntimeError(f"{prefix}_publication_volume_drop:{key}")


def build_socrata_store_and_completion(
    config: SocrataStoreConfig,
) -> tuple[SocrataProfileStore, SourceProfileCompletion]:
    """Construct the store and managed completion controller for one Socrata state board source."""
    received_profile_sql = (
        config.received_profile_sql
        or """normalized_payload->>'visibility' = 'public'
        AND json_typeof(raw_payload->'roster_occurrences') = 'array'
        AND json_array_length(raw_payload->'roster_occurrences') > 0"""
    )
    policy = ProfileSourcePolicy(
        source_key=config.source_key,
        schema_version=config.schema_version,
        jurisdiction=config.jurisdiction,
        categories=config.categories,
        error_prefix=config.error_prefix,
        received_profile_sql=received_profile_sql,
        guarded_public_sql=config.guarded_public_sql,
        invalid_fact_sql=_build_invalid_fact_sql(config),
    )
    source_store = SocrataProfileStore(policy, config)
    return source_store, SourceProfileCompletion(source_store, config.importer)
