# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Source-local adoption preserves other sources, predecessor evidence and rollback."""

import os
import re
from datetime import datetime, timedelta
from uuid import uuid4

import pytest
from sqlalchemy import insert, text
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.engine import make_url

from db import models
from process import source_profile_result_archive as archive


def native_source_copy():
    """Use the same bounded native model copier for every synthetic source family."""
    return archive.native.ReferenceFamilySourceCopy(archive.native.native_copy_projection, 16 * 1024 * 1024, 300)


def _database_url():
    raw = os.environ.get("HLTHPRT_SOURCE_PROFILE_ARCHIVE_TEST_DSN")
    if not raw:
        pytest.skip("HLTHPRT_SOURCE_PROFILE_ARCHIVE_TEST_DSN is not set")
    url = make_url(raw)
    assert url.host in {"127.0.0.1", "localhost"} and url.port in {5432, 5440}
    assert re.fullmatch(r"hc_source_profile_[0-9a-f]{32}", url.database or "")
    return url.set(drivername="postgresql+asyncpg").render_as_string(hide_password=False)


async def _create_family(session, schema, *, projection=False):
    spec = archive.native.ReferenceFamilySpec(
        "source-profile-fixture",
        (
            *archive.MODELS,
            *((models.ProviderProfileProjection,) if projection else ()),
            models.ProviderProfileSourcePublication,
            models.ProviderProfileSourcePin,
        ),
    )
    await archive.native._create_model_family(session, spec, schema, create_indexes=False)
    await archive.native._create_model_indexes(session, spec, schema, create_constraints=True)
    for statement in archive.pins.statement_pin_guard_statements(schema):
        await session.execute(text(statement))
    for statement in archive.pins.pin_policy_statements(schema):
        await session.execute(text(statement))


def _artifact_row(run, artifact_id):
    return {
        "artifact_id": artifact_id,
        "run_id": run["run_id"],
        "source_key": run["source_key"],
        "file_name": "manifest.json",
        "source_url": "https://example.org/profile",
        "category": "profile",
        "content_sha256": "b" * 64,
        "content_bytes": 100,
    }


def seed_fact_descriptor(importer):
    """Return the synthetic seed (category, fact_type, display) for one state-profile importer."""
    if archive.SOURCES[importer][0] == "cms-order-referring":
        return ("prescribing_authorizations", "cms_order_and_referring_eligibility", "Synthetic Medicare eligibility")
    if archive.SOURCES[importer][0] == "cms-open-payments-trials":
        return (
            "clinical_trials",
            "clinical_trial_investigator",
            "NCT99900001 — Synthetic Trial (Phase 3, Recruiting)",
        )
    if archive.SOURCES[importer][0] in {
        "texas-tmb",
        "washington-doh",
        "connecticut-dcp",
        "colorado-dora",
        "virginia-bom",
        "new-jersey-njhcp",
        "maryland-mbp",
        "alabama-albme",
        "delaware-dpr",
        "oregon-omb",
        "kansas-ksbha",
    }:
        return ("licenses", "state_licensure_record", "Synthetic license")
    return ("education", "education_history", "Synthetic school")


def _seed_rows(importer):
    run = retained_run(importer)
    source_key, version, _ = archive.SOURCES[importer]
    fact_category, fact_type, fact_display = seed_fact_descriptor(importer)
    artifact_id = uuid4().hex * 2
    record_id = uuid4().hex * 2
    fact_id = uuid4().hex * 2
    retained_rows = (
        run,
        _artifact_row(run, artifact_id),
        {
            "record_id": record_id,
            "run_id": run["run_id"],
            "artifact_id": artifact_id,
            "source_key": source_key,
            "source_record_key": "synthetic-license",
            "raw_payload": {},
            "normalized_payload": {"visibility": "public", "schema_version": version},
            "matched_npi": 1234567890,
            "match_status": "deterministic",
            "match_evidence": {"method": "retained_registry", "registry_generation": "d" * 64},
        },
        {
            "fact_id": fact_id,
            "run_id": run["run_id"],
            "source_record_id": record_id,
            "npi": 1234567890,
            "logical_fact_key": "c" * 64,
            "category": fact_category,
            "fact_type": fact_type,
            "display": fact_display,
            "value_json": (
                {"nct_id": "NCT99900001", "program_years": [2025], "clinicaltrials_verified": True}
                if source_key == "cms-open-payments-trials"
                else {}
            ),
            "availability": "available",
            "assertion_type": "reported",
            "verification_status": "source",
            "source_json": {
                **run["source_manifest"]["source"],
                "schema_version": version,
                "source_record_id": record_id,
                "run_id": run["run_id"],
            },
            "sensitive": False,
            "public_default": True,
            "published_at": run["finished_at"],
        },
        {
            "source_key": source_key,
            "current_run_id": run["run_id"],
            "previous_run_id": None,
            "published_at": run["finished_at"],
        },
    )

    return retained_rows


async def _seed(session, schema, importer, *, parent_run_id=None):
    if importer == archive.PROJECTION_IMPORTER:
        assert parent_run_id is None
        return await _seed_florida(session, schema)
    retained_rows = _seed_rows(importer)
    if parent_run_id is not None:
        artifact = (
            (
                await session.execute(
                    text(f'SELECT * FROM "{schema}".provider_profile_artifact WHERE run_id=:run'),
                    {"run": parent_run_id},
                )
            )
            .mappings()
            .one()
        )
        retained_rows[0]["source_manifest"].update(
            categories=["education", "training", "certifications", "specialties"],
            reprocess_from=parent_run_id,
            expected_current_run_id=parent_run_id,
            reprocessing={
                "source_run_id": parent_run_id,
                "artifact_id": artifact["artifact_id"],
                "manifest_sha256": artifact["content_sha256"],
                "response_envelopes_sha256": "e" * 64,
            },
        )
    metadata = archive.native.MetaData(schema=schema)
    for model, stored_row in zip(
        (*archive.MODELS, models.ProviderProfileSourcePublication), retained_rows, strict=True
    ):
        table = model.__table__.to_metadata(metadata, schema=schema)
        if model is models.ProviderProfileSourcePublication:
            await session.execute(
                pg_insert(table)
                .values(stored_row)
                .on_conflict_do_update(
                    index_elements=["source_key"],
                    set_={
                        "previous_run_id": table.c.current_run_id,
                        "current_run_id": stored_row["current_run_id"],
                        "published_at": stored_row["published_at"],
                    },
                )
            )
        else:
            await session.execute(insert(table), stored_row)
    return retained_rows[0]["run_id"]


async def _drop_family(session, schema):
    names = (*archive.TABLES, "provider_profile_source_publication", archive.pins.TABLE)
    await session.execute(text("DROP TABLE " + ", ".join(archive._table(schema, name) for name in names) + " RESTRICT"))
    await session.execute(text(f'DROP FUNCTION "{schema}".provider_profile_pinned_run_guard() RESTRICT'))
    await session.execute(text(f'DROP FUNCTION "{schema}".provider_profile_pinned_truncate_guard() RESTRICT'))
    await session.execute(text(f'DROP FUNCTION "{schema}".provider_profile_attached_pin_guard() RESTRICT'))
    await session.execute(text(f'DROP SCHEMA "{schema}" RESTRICT'))


_RETAINED_CATEGORIES_BY_JURISDICTION = {
    "MA": ["education", "training"],
    "KY": ["education"],
    "TN": ["education", "training", "specialties"],
    "RI": ["education", "specialties", "privileges"],
    "NY": ["education", "training", "certifications"],
    "IL": ["education", "training", "certifications", "privileges", "languages", "licenses"],
    "TX": ["licenses", "locations", "regulatory_actions"],
    "WA": ["licenses", "regulatory_actions"],
    "CT": ["licenses", "locations", "regulatory_actions"],
    "CO": ["licenses", "specialties", "regulatory_actions"],
    "VA": [
        "licenses",
        "education",
        "training",
        "certifications",
        "privileges",
        "specialties",
        "professional_experience",
        "academic_appointments",
        "publications",
        "regulatory_actions",
    ],
    "NJ": [
        "licenses",
        "education",
        "training",
        "certifications",
        "specialties",
        "languages",
        "privileges",
        "academic_appointments",
        "regulatory_actions",
    ],
    "MD": [
        "licenses",
        "locations",
        "education",
        "training",
        "certifications",
        "specialties",
        "privileges",
        "regulatory_actions",
    ],
    "AL": ["licenses", "education", "specialties", "regulatory_actions"],
    "DE": ["licenses", "locations", "regulatory_actions"],
    "OR": [
        "licenses",
        "demographics",
        "locations",
        "education",
        "training",
        "specialties",
        "languages",
        "regulatory_actions",
    ],
    "KS": ["licenses", "locations", "education", "specialties", "regulatory_actions"],
    "US": ["prescribing_authorizations"],
}
_RETAINED_AGENCY_BY_JURISDICTION = {
    "MA": "Massachusetts Board of Registration in Medicine",
    "KY": "Kentucky Board of Medical Licensure",
    "TN": "Tennessee Department of Health",
    "RI": "Rhode Island Department of Health",
    "NY": "New York State Department of Health",
    "IL": "Illinois Department of Financial and Professional Regulation",
    "TX": "Texas Medical Board",
    "WA": "Washington State Department of Health",
    "CT": "Connecticut Department of Public Health",
    "CO": "Colorado Department of Regulatory Agencies",
    "VA": "Virginia Board of Medicine",
    "NJ": "New Jersey Division of Consumer Affairs",
    "MD": "Maryland Board of Physicians",
    "AL": "Alabama Board of Medical Examiners and Medical Licensure Commission",
    "DE": "Delaware Division of Professional Regulation",
    "OR": "Oregon Medical Board",
    "KS": "Kansas State Board of Healing Arts",
    "US": "Centers for Medicare & Medicaid Services",
}
_RETAINED_COVERAGE_BY_JURISDICTION = {
    "TN": "regular_md_do_all_ranks_statuses_locations",
    "RI": "active_md_do_excluding_limited_volunteer",
    "NY": "supported_nppes_derived_ny_physician_license_roots",
    "IL": "active_illinois_036_physicians_and_surgeons",
    "TX": "active_texas_physicians_and_pit_permits",
    "WA": "active_washington_physicians_and_limited_training_licenses",
    "CT": "active_connecticut_physicians_and_resident_physicians",
    "CO": "active_colorado_physicians_compact_and_training_licenses",
    "VA": "nppes_va_md_do_physician_profiles",
    "NJ": "nppes_nj_md_do_physician_profiles",
    "MD": "nppes_md_md_do_physician_profiles",
    "AL": "active_alabama_md_do_and_limited_physician_licenses",
    "DE": "active_delaware_physicians_and_acgme_training_licenses",
    "OR": "nppes_or_md_do_physician_profiles",
    "KS": "nppes_ks_md_do_physician_profiles",
    "US": "nationwide_medicare_ffs_order_and_referring_eligibility",
}


_RETAINED_SCOPE_BY_IMPORTER = {
    "cms-order-referring": (
        ["prescribing_authorizations"],
        "Centers for Medicare & Medicaid Services",
        "nationwide_medicare_ffs_order_and_referring_eligibility",
    ),
    "cms-open-payments-trials": (
        ["clinical_trials"],
        "Centers for Medicare & Medicaid Services / National Library of Medicine",
        "nationwide_cms_open_payments_research_pi_clinical_trials",
    ),
}


def retained_run(importer_id, run_id=None):
    """Build a synthetic completed state-profile run payload for archive tests."""
    if importer_id == archive.PROJECTION_IMPORTER:
        return florida_run(run_id)
    source_key, version, jurisdiction = archive.SOURCES[importer_id]
    if importer_id in _RETAINED_SCOPE_BY_IMPORTER:
        categories, agency, coverage = _RETAINED_SCOPE_BY_IMPORTER[importer_id]
    else:
        categories = _RETAINED_CATEGORIES_BY_JURISDICTION[jurisdiction]
        agency = _RETAINED_AGENCY_BY_JURISDICTION[jurisdiction]
        coverage = _RETAINED_COVERAGE_BY_JURISDICTION.get(jurisdiction, "synthetic_registry_cohort")
    return {
        "run_id": run_id or uuid4().hex,
        "source_key": source_key,
        "schema_version": version,
        "jurisdiction": jurisdiction,
        "status": "completed",
        "source_manifest": {
            "source": {
                "source_key": source_key,
                "source_kind": archive.source_kind_for(importer_id),
                "jurisdiction": jurisdiction,
                "agency": agency,
                "coverage_scope": coverage,
                "registry_generation": "d" * 64,
            },
            "max_providers": None,
            "categories": categories,
            "snapshot_sha256": "d" * 64,
            "cohort_sha256": "c" * 64,
            "full_cohort_licenses": 1,
            "requested_licenses": 1,
            "resume_from": None,
            "expected_current_run_id": None,
            "control_run_id": "source-control-provenance-only",
            **({"license_types": ["MD", "DO"]} if jurisdiction == "RI" else {}),
        },
        "metrics": {"published": True},
        "error": None,
        "started_at": datetime(2026, 1, 1),
        "finished_at": datetime(2026, 1, 2),
    }


def florida_run(run_id=None):
    """A complete synthetic ordinary publication, shared by both paired checkouts."""
    from process.florida_mqa_profile import DEFAULT_SOURCE_KEYS

    source_keys = list(DEFAULT_SOURCE_KEYS)
    return {
        "run_id": run_id or uuid4().hex,
        "source_key": "florida-mqa",
        "jurisdiction": "FL",
        "schema_version": "provider-profile/v1",
        "status": "completed",
        "started_at": datetime(2026, 1, 1),
        "finished_at": datetime(2026, 1, 2),
        "error": None,
        "source_manifest": {
            "sources": source_keys,
            "partial_publish_reasons": [],
            "allow_volume_drop": False,
            "publication_guard": {"min_first_publish_providers": 1, "min_publish_ratio": 0.8},
        },
        "metrics": {
            "published_providers": 1,
            "publication": {"publication": "atomic_table_swap", "published_rows": 1},
            "selected_sources": source_keys,
            "source_records": len(source_keys),
            "source_metrics": {
                name: {
                    "schema_complete": True,
                    "rows": 1,
                    "matched": 1,
                    "facts": 1,
                    "quarantined_rows": 0,
                    "max_quarantined_rows": 0,
                    "max_quarantined_ratio": 0,
                    "header_sha256": "a" * 64,
                }
                for name in source_keys
            },
        },
    }


async def _seed_florida(session, schema, *, day=0, unrelated=False):
    """Retain a closed synthetic projection with unrelated CMS evidence optional."""
    run = florida_run()
    run["started_at"] += timedelta(days=day)
    run["finished_at"] += timedelta(days=day)
    if unrelated:
        run["source_key"] = "cms-doctors"
    metadata = archive.native.MetaData()

    async def store(model, values):
        await session.execute(insert(model.__table__.to_metadata(metadata, schema=schema)), values)

    await store(models.ProviderProfileImportRun, run)
    for source_key in run["source_manifest"]["sources"]:
        await _seed_florida_evidence(store, run["run_id"], source_key)
    if not unrelated:
        await store(
            models.ProviderProfileProjection,
            {
                "npi": 1234567890,
                "generation_id": run["run_id"],
                "schema_version": "provider-profile/v1",
                "profile_json": {},
                "source_keys": ["florida-mqa"],
                "published_at": run["finished_at"],
            },
        )
    return run["run_id"]


async def _seed_florida_evidence(store, run_id, source_key):
    """Retain one artifact, source record and matched fact without reference imports."""
    artifact_id, record_id = uuid4().hex * 2, uuid4().hex * 2
    await store(
        models.ProviderProfileArtifact,
        {
            "artifact_id": artifact_id,
            "run_id": run_id,
            "source_key": source_key,
            "file_name": "synthetic.txt",
            "source_url": "https://example.invalid/source",
            "category": "profile",
            "content_sha256": "b" * 64,
            "content_bytes": 1,
        },
    )
    await store(
        models.ProviderProfileSourceRecord,
        {
            "record_id": record_id,
            "run_id": run_id,
            "artifact_id": artifact_id,
            "source_key": source_key,
            "source_record_key": "synthetic",
            "raw_payload": {},
            "matched_npi": 1234567890,
            "match_status": "deterministic",
        },
    )
    await store(
        models.ProviderProfileFact,
        {
            "fact_id": uuid4().hex * 2,
            "run_id": run_id,
            "source_record_id": record_id,
            "npi": 1234567890,
            "logical_fact_key": uuid4().hex * 2,
            "category": "license",
            "fact_type": "license",
            "display": "Synthetic",
            "value_json": {},
            "assertion_type": "source",
            "verification_status": "source",
            "source_json": {},
        },
    )
