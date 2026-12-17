# Data Sources

This page is the canonical source registry for `healthcare-mrf-api`.
It documents every active import source family, which importer consumes it, and what data it powers.

Most importers resolve current files/distributions at runtime (from catalog APIs or source landing pages) instead of pinning one static artifact forever.

## Active Source Registry

| Source website | Dataset families used in this repo | Importers using it | Main outputs |
| --- | --- | --- | --- |
| <https://data.cms.gov/> | Medicare physician claims, Medicare Part D prescriber/spending, Part D formulary/pharmacy files, Medicare enrollment dashboard data APIs, provider-enrollment datasets | `claims-pricing`, `drug-claims`, `partd-formulary-network`, `medicare-enrollment`, `provider-enrichment` | procedure pricing, prescription claims, pharmacy activity/formulary coverage, Medicare enrollment stats, PECOS sidecar enrichment |
| <https://www.cms.gov/medicare/coding-billing/place-of-service-codes/code-sets> | CMS Place of Service code set | `code-sets` | `POS` rows in `code_catalog` for PTG service-code display |
| <https://bluebutton.cms.gov/fhir/CodeSystem/CLM-REV-CNTR-CD/> | CMS Blue Button Claim Revenue Center CodeSystem | `code-sets` | `RC` rows in `code_catalog` for revenue-code display |
| <https://www.cms.gov/medicare/payment/prospective-payment-systems/acute-inpatient-pps/ms-drg-classifications-and-software> | CMS MS-DRG definitions manual and ICD-10-CM/PCS MS-DRG indexes | `ms-drg` | `MS_DRG` and observed `ICD10PCS` rows in `code_catalog`; MS-DRG to ICD-10-CM/PCS grouping links in `code_relationship` |
| CDC ICD-10-CM, NLM MeSH, NLM RxNorm, NLM/UMLS SNOMED CT US, RxClass MED-RT | Official condition, drug, synonym, crosswalk, relationship, and MeSH-root clinical-area terminology | `clinical-reference` | unified `code_catalog`, `code_synonym`, `code_crosswalk`, `code_relationship`, and `clinical_area*` reference tables, with synonyms stored only in `code_synonym` |
| <https://data.cms.gov/provider-data/> | Provider Data Catalog distributions (Doctors & Clinicians, Hospital General Information, HCAHPS, Nursing Homes, Home Health & HHCAHPS, Dialysis, Hospital Complications & Deaths, Unplanned Visits/Readmissions, Timely & Effective Care, Outpatient Imaging Efficiency, ASC Facility Quality) | `cms-doctors`, `facility-anchors`, `cms-star-ratings` | clinician-practice location rows, hospital anchor rows, Care Compare facility star ratings, clinical outcome measures, and CCN↔NPI / hospital-price crosswalks |
| <https://www.cms.gov/marketplace/resources/data/public-use-files> | Federally facilitated marketplace PUF families (plans, issuers, rates, transparency metadata) | `mrf`, `plan-attributes` | marketplace plan/issuer/formulary/network/rates datasets |
| <https://www.cms.gov/marketplace/resources/data/state-based-public-use-files> | State-based exchange plan/rate/attribute files | `mrf`, `plan-attributes` | state-exchange plan and pricing coverage where configured |
| repo curated master list, payer/TPA public transparency pages, configured platform resolvers, CMS TiC schema references | decentralized payer Transparency in Coverage MRF source registry and schema references | `mrf-source-discovery` | searchable payer/source/plan/file URL catalog, including issuer and TPA-hosted sources, for PTG discovery and selected full PTG imports |
| <https://download.cms.gov/nppes/NPI_Files.html> | NPPES NPI dissemination files | `npi` (canonical), `provider-enrichment` (NPPES field-mapping support) | provider identities, names, addresses, taxonomies, identifiers |
| <https://data.cms.gov/provider-characteristics/medicare-provider-supplier-enrollment/medicare-fee-for-service-public-provider-enrollment> | Medicare FFS provider enrollment subfiles (additional NPIs, reassignment, address, secondary specialty) | `provider-enrichment` | Medicare enrollment flags, reassignment relationships, summary sidecars |
| <https://www.cms.gov/Medicare/Quality-Payment-Program/Quality-Payment-Program.html> | Public QPP measure files/feeds used by quality modeling | `provider-quality` | provider quality measures/domain scores and rating inputs |
| <https://www.atsdr.cdc.gov/place-health/php/svi/index.html> | CDC/ATSDR Social Vulnerability Index inputs | `provider-quality` | socioeconomic risk overlays for provider quality scoring |
| <https://chronicdata.cdc.gov/500-Cities-Places/PLACES-Local-Data-for-Better-Health-ZCTA-Data-2025/qnzd-25i4/about_data> | CDC PLACES ZCTA public health indicators | `places-zcta` | normalized ZIP/ZCTA health indicator tables |
| <https://api.census.gov/data.html> | ACS 5-year, Decennial, and CBP ZIP/ZCTA profile APIs | `geo-census` | `geo_zip_census_profile` ZIP socioeconomic/demographic metrics |
| <https://lehd.ces.census.gov/data/> | LEHD/LODES WAC files | `lodes` | tract-to-ZIP workplace demand aggregates |
| <https://www.huduser.gov/hudapi/public/usps?type=2&query=All> | HUD USPS tract-to-ZIP crosswalk API | `lodes` | tract-to-ZIP allocation weights (token-backed path) |
| <https://www2.census.gov/geo/docs/maps-data/data/rel2020/zcta520/tab20_zcta520_tract20_natl.txt> | Census tract↔ZCTA relationship file | `lodes` | public fallback tract-to-ZIP mapping when HUD token is unavailable |
| <https://data.hrsa.gov/data/download> | HRSA health-center service delivery/look-alike files | `facility-anchors` | FQHC facility anchor coverage |
| <https://data.medicaid.gov/> | SDUD, NADAC, FUL datasets | `pharmacy-economics` | state/NDC reimbursement and gross-margin reference tables |
| <https://www.nucc.org/index.php/21-provider-taxonomy> | NUCC provider taxonomy code set | `nucc` | taxonomy lookups used by NPI/provider filtering |
| <https://www.fda.gov/drugs/besaferx-your-source-online-pharmacy-information/locate-state-licensed-online-pharmacy> | FDA BeSafeRx board directory for discovery | `pharmacy-license` | state board source discovery, coverage metadata |
| State board endpoints (see below) | State-specific machine-readable exports/APIs/search adapters | `pharmacy-license` | pharmacy license status, discipline, and activity evidence |
| repo support file `support/zip/geo_city_public.csv` | local ZIP/city/state/lat/lng seed table | `geo` | baseline `geo_zip_lookup` data and local geo expansion |
| Configured payer TOC/rate/provider-reference URLs (TiC) | Transparency in Coverage machine-readable files | `ptg` | TiC TOC index plus in-network/allowed/provider-reference ingestion |
| Internal repository tables only (no external fetch) | unified address/entity materialization from existing imported tables | `entity-address-unified` | `entity_address_unified` search layer across NPI/providers/facilities |

## State Board Sources With Explicit Adapters

`pharmacy-license` currently includes concrete adapters for these machine-readable endpoints:

- TX: <https://www.pharmacy.texas.gov/downloads/phydsk.csv>
- FL: `mqa-internet.doh.state.fl.us` CSV export endpoint (`ExportToCsv`)
- CO Socrata: <https://data.colorado.gov/resource/7s5z-vewr.csv>
- WA Socrata: <https://data.wa.gov/resource/qxh8-f4bd.csv>
- NY ROSA API: <https://api.nysed.gov/rosa/V2/findPharmacies>
- MA board export API: <https://healthprofessionlicensing-api.mass.gov/api-public/export/data/board>
- NJ verification search adapter: <https://newjersey.mylicense.com/Verification_Bulk/Search.aspx?facility=Y>

Other states use discovery-driven machine-readable extraction via FDA BeSafeRx links where a direct adapter is not hardcoded.

## Code-set Publication

`code-sets` and `ms-drg` prepare isolated candidates and remain `finalizing` until a protected one-shot publisher commits the complete catalog exchange and managed completion. Code sets preserve omitted source keys. Both accepted `HLTHPRT_CODE_SETS_PUBLICATION_MODE` values (`native` and `legacy-mutable`) use this path; the compatibility selector no longer grants direct writes to serving tables. Standalone runs prepare candidates without publishing.

The authenticated worker launcher accepts the `scoped-catalog-publisher` role only for the actual persisted run, attempt, node and expected logical generation. It creates one deterministic Job and preserves a failed Job and candidate for review. Job success alone does not complete the import. Ordinary importer and API roles require native SELECT-only access to published data, and the publisher runs separately with its own PostgreSQL configuration.

The launcher references only the fixed `scoped-catalog-publisher` Secret and service account. Secret keys `dsn`, `schema`, `owner-role`, `reader-roles`, `copy-max-bytes` and `timeout-seconds` provide the corresponding `HLTHPRT_SCOPED_CATALOG_PUBLISHER_*` settings. All six settings are mandatory; there is no application-credential fallback. Reader roles are a JSON string array, native COPY is bounded to at most 2 GiB and the transaction timeout to at most 600 seconds. The protected command accepts only `--run-id`, `--attempt-id`, `--attempt-started-at`, `--node-id`, `--expected-lineage-id` and `--expected-generation`; it derives the importer and complete source-generation vector from the real managed handoff.

### Claims, prescription and clinical writers

Set `HLTHPRT_SHARED_CATALOG_INPUT_OWNER` on acquisition workers to enable private loading schemas for `claims-pricing` (including `claims-procedures`), `drug-claims` and `clinical-reference`. The acquisition and publisher roles both need membership in that input owner role. The publisher also needs membership in the owner roles for the shared dictionary and companion tables. Set its `companion-owner` secret key to the companion table owner. Claims publication also uses the `taxonomy-publication-schema` and `taxonomy-publisher-role` keys for the procedure taxonomy reader.

Run the database migration and configure all affected writers before changing serving table privileges. In this mode a managed, full import publishes its dictionary contribution and companion tables together. A retried finalizer can resume from its persisted handoff after its workspace is gone. Readers keep using the current tables while the publisher builds and validates the replacement. Rollback restores the retained generation if it still matches the published one.

## Notes

- External websites are import-time dependencies; the API serves local PostgreSQL tables at request time.
- Some imports can optionally use local override files/URLs via `HLTHPRT_*` environment variables.
- Dataset freshness is determined by each importer’s latest successful publish cycle.
- Clinical areas are public MeSH tree-root buckets plus RxClass/MED-RT drug-to-condition area links. CPT/HCPCS/CDT-to-area mappings are not generated without an official licensed mapping source.
- MS-DRG to ICD-10-CM/PCS rows are grouping relationships in `code_relationship`, not equivalent procedure crosswalks. Do not use them to auto-expand CPT/HCPCS pricing searches.
- CPT/CDT codes and labels may appear when observed in claims, PTG, or MRF source data. They are recorded as source-observed text, not as an official AMA CPT or ADA CDT dictionary import; HCPCS Level I does not bypass CPT licensing.
- NLM-derived data must carry the NLM attribution statement documented in [imports/clinical-reference.md](./imports/clinical-reference.md).
