# Import Processes

This repository has multiple import pipelines. Each command below is a separate operational unit with its own source family and tables.
For the canonical source website registry, see [../data-sources.md](../data-sources.md).

## Provider and PTG candidate storage

Rooted graph and practitioner acquisition, provider publication, and guarded PTG
V4 snapshot maps, supporting dictionaries, and tax-identity output load isolated
candidates with bounded native COPY. Set-based validation and aggregate accounting
replace bulk foreign keys and custom per-record INSERT guards. Candidate indexes
finish before indexed set-based anti-joins validate relationships and the
complete snapshot is attached and published in its transaction. Existing snapshots
remain available to readers.

The PTG supporting dictionaries cover NPI scope, components, patterns, prefix
ownership, heavy owners, and source tax observations. Relation manifests and snapshot diagnostics retain
their bounded metadata state checks.

Practitioner work lists are copied into detached acquisition candidates before
their primary, unique, and claim indexes are built. Incremental acquisition work
retains the indexes required for deduplication and lease selection. Native work
state checks are installed after initial loading and continue to protect lease
updates; historical work retains its original checks. Generic
provider page merging likewise retains its existing indexed working storage;
relationship checks run set-wise before its validation transition. This change
does not claim an end-to-end speedup for that working layer.

Before migrating these storage paths, stop affected old workers through their
normal owner workflow and retain their run identities for audit. Unfinished old
acquisitions and PTG builds require a fresh run or operation identity after the
migration; do not resume their partially loaded storage. The explicit errors are
`provider_directory_rooted_graph_rerun_required`,
`practitioner_acquisition_rerun_required`, and `ptg_snapshot_rerun_required`.
Completed historical storage and indexes remain intact. Failure rollback and
exact retries on the new candidate path remain supported.

Migration preparation commits write fences before validating historical bounds
with reader-compatible locks. Internal bulk foreign keys are replaced with
candidate relationship checks and explicit set-based deletion behavior. External
relationships from separate writer contracts retain their existing enforcement.
If preparation is interrupted,
rerun the migration before restarting imports; do not remove its fences by hand.
Only the final catalog changes require brief exclusive locks. Existing historical
indexes are reused, and validation scans do not copy historical rows.

The four candidate-storage revisions beginning with
`20261005100000_rooted_graph_set_validation` require an online Alembic connection.
They inspect actual catalog identities, constraints, and grants and commit
preparation separately from validation and cutover. Offline `--sql` generation
fails explicitly before their DDL or revision stamp; it remains supported for
the historical prefix through `20261005020000_custom_import_sealed_append_plans`.
Apply these conversions online; do not stamp them without running their work.

## Imports at a Glance

| Import | Start command | Finish step | Purpose |
| --- | --- | --- | --- |
| MRF | `python main.py start mrf` | `process.MRF`, `process.MRF_finish`, or `finish mrf` | Marketplace issuer, plan, network, formulary, and transparency ingestion |
| Plan attributes | `python main.py start plan-attributes` | `process.Attributes` worker | Marketplace plan attributes, prices, benefits, and rating areas |
| PTG | `python main.py start ptg` | no separate finish command | Transparency in Coverage table-of-contents and file ingestion |
| MRF source discovery | `python main.py start mrf-source-discovery` | none | Lightweight payer and TPA-hosted MRF URL, source, plan, and file metadata catalog for PTG search/import targeting |
| RC/POS code sets | `python main.py start code-sets` | none | official Revenue Center and CMS Place of Service labels in `code_catalog` |
| MS-DRG reference | `python main.py start ms-drg` | none | CMS MS-DRG labels plus MS-DRG to ICD-10-CM/PCS grouping relationships |
| Clinical reference | `python main.py start clinical-reference` | none | official-code condition, treatment, clinical-area, and crosswalk reference tables |
| NPI | `python main.py start npi` | inline shutdown in `process.NPI` | NPPES provider directory import |
| NUCC | `python main.py start nucc` | shutdown publish in worker | NUCC taxonomy import |
| Geo | `python main.py start geo` | none | ZIP/city/state lookup support load |
| Geo Census | `python main.py start geo-census` | none | Census ZIP/ZCTA profile metrics for local geo enrichment |
| PLACES ZCTA | `python main.py start places-zcta` | `process.PlacesZcta`, `process.PlacesZcta_finish` | CDC PLACES ZIP/ZCTA health indicator metrics |
| Claims pricing | `python main.py start claims-pricing` | `process.ClaimsPricing_finish` worker or `finish claims-pricing` | Medicare physician procedure and cost imports |
| Drug claims | `python main.py start drug-claims` | `process.DrugClaims_finish` worker or `finish drug-claims` | Medicare Part D provider-drug imports |
| Provider quality | `python main.py start provider-quality` | `process.ProviderQuality_finish` worker or `finish provider-quality` | Quality scoring inputs and provider benchmarks |
| Provider enrichment | `python main.py start provider-enrichment` | `process.ProviderEnrichment` or `process.ProviderEnrichment_finish` | PECOS / Medicare enrollment sidecar import |
| Provider Directory FHIR | `python main.py start provider-directory-fhir` | shutdown metrics in worker | payer Provider Directory FHIR source/capability/resource catalog import |
| Part D formulary network | `python main.py start partd-formulary-network` | `process.PartDFormularyNetwork_finish` worker or `finish partd-formulary-network` | Medicare Part D pharmacy activity and medication cost data |
| Pharmacy license | `python main.py start pharmacy-license` | `process.PharmacyLicense_finish` worker or `finish pharmacy-license` | State pharmacy board license normalization (direct connectors + machine-readable discovery) |
| LODES workplace demand | `python main.py start lodes` | shutdown publish in worker | LEHD workplace demand by ZCTA with tract-to-ZIP crosswalk validation |
| Medicare enrollment | `python main.py start medicare-enrollment` | shutdown publish in worker | county-canonical Medicare enrollment with ZIP allocation |
| CMS doctors | `python main.py start cms-doctors` | shutdown publish in worker | Medicare doctors and clinicians practice-location coverage |
| New York physician profiles | managed import API: `new-york-nypp-profile`, empty parameters | atomic publication in `process.NewYorkNYPPProfile` | physician education, postgraduate training, and reported board certifications |
| Facility anchors | `python main.py start facility-anchors` | shutdown publish in worker | HRSA FQHC and CMS hospital anchor coverage |
| CMS Care Compare star ratings & outcomes | `python main.py start cms-star-ratings` | shutdown publish in worker | CMS.gov Care Compare facility star ratings (hospitals, HCAHPS, SNFs, home health, dialysis), hospital clinical outcomes, outpatient/ASC quality, and NPI + hospital-price crosswalks (monthly freshness check) |
| Pharmacy economics | `python main.py start pharmacy-economics` | shutdown publish in worker | SDUD + NADAC + FUL state/NDC economics reference |
| Entity address unified | `python main.py start entity-address-unified` | shutdown publish in worker | unified address/entity materialization from imported provider/facility sources |

## Per-import Documentation
- [MRF import](./mrf.md)
- [Plan attributes import](./plan-attributes.md)
- [PTG import](./ptg.md)
- [MRF source discovery import](./mrf-source-discovery.md)
- [RC/POS code sets import](./code-sets.md)
- [MS-DRG reference import](./ms-drg.md)
- [Clinical reference import](./clinical-reference.md)
- [NPI import](./npi.md)
- [NUCC import](./nucc.md)
- [Geo lookup import](./geo.md)
- [Geo Census ZIP profile import](./geo-census.md)
- [PLACES ZCTA import](./places-zcta.md)
- [Claims pricing import](./claims-pricing.md)
- [Drug claims import](./drug-claims.md)
- [Provider quality import](./provider-quality.md)
- [Provider enrichment import](./provider-enrichment.md)
- [Provider Directory FHIR import](./provider-directory-fhir.md)
- [Provider Directory endpoint support matrix](./provider-directory-endpoint-support.md)
- [Part D formulary and pharmacy network import](./partd-formulary-network.md)
- [Pharmacy license import](./pharmacy-license.md)
- [LODES workplace demand import](./lodes.md)
- [Medicare enrollment import](./medicare-enrollment.md)
- [CMS doctors import](./cms-doctors.md)
- [Facility anchors import](./facility-anchors.md)
- [CMS Care Compare star ratings and clinical outcomes import](./cms-star-ratings.md)
- [Pharmacy economics import](./pharmacy-economics.md)
- [Entity address unified import](./entity-address-unified.md)

## New York Physician Profiles

The managed importer acquires every supported New York physician license root from a complete NPPES registry snapshot. It retains unmatched records and ambiguous searches; coverage is registry-derived, not a state physician census. NYSED Medicine verification supports identity corroboration and remains separately identified retained evidence.

Configure these values before starting an import:

| Environment variable | Meaning |
| --- | --- |
| `HLTHPRT_NYSED_PUBLIC_API_KEY` | Request header required by the public NYSED verification service |
| `HLTHPRT_NYPP_MAX_RETAINED_BYTES` | Positive byte budget for files retained by the attempt |
| `HLTHPRT_NYPP_MAX_BUNDLE_BYTES` | Positive byte budget for the publication metadata inventory |
| `HLTHPRT_NYPP_DEADLINE_SECONDS` | Positive elapsed-time budget in seconds |
| `HLTHPRT_NYPP_ARTIFACT_ROOT` | Optional retained-file directory; defaults to `/work/new-york-nypp` |

The required budgets have no defaults. Size worker memory and storage for the registry snapshot, metadata inventory, serialization overhead, and retained history. The worker timeout covers the configured deadline plus five minutes; an external job deadline must also allow startup and cleanup. Budget exhaustion, cancellation, or incomplete acquisition leaves the previous publication in place. Provider limits and partial-source parameters are rejected.

## Shared Operational Rules

- New or changed high-volume paths must follow [bulk loading and snapshot publication](./bulk-loading.md): replace per-row database validation with equivalent set-based checks, prepare indexes off the serving snapshot, and publish atomically with retained rollback.
- Use `--test` where supported before large imports.
- Publish style is importer-specific: direct load, validated direct replace, `_old` swap rollback, or snapshot pointer update.
- Keep `_old` tables only for importers whose runbook documents them as rollback assets.
- MRF source-discovery schedules, TPA smokes, and post-deploy checks are documented in [../devops/mrf-source-discovery.md](../devops/mrf-source-discovery.md).
- `claims-procedures` remains a CLI compatibility alias for `claims-pricing`, but `claims-pricing` is the canonical command.
- Avoid running `ClaimsPricing_finish` and `DrugClaims_finish` at the same time.
- Run `ProviderQuality_finish` in its own finalize window as well.
