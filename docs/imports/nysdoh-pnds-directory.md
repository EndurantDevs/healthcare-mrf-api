# NYSDOH PNDS Quarterly Bulk Provider Directory

This importer acquires the quarterly New York State Department of Health (NYSDOH)
Provider Network Data System (PNDS) open dataset published on Health Data NY
(`https://health.data.ny.gov`) and normalizes selected payers into the `M5` FHIR
Plan-Net resource surface (`Location`, `Organization`, `OrganizationAffiliation`,
`Practitioner`, `PractitionerRole`).

No account, registration, API key, or egress proxy is required. Downloads run
directly over verified HTTPS with strict host allow-listing (`api.us.socrata.com`
for catalog discovery, `health.data.ny.gov` for view metadata and archive entry
points, and Socrata's `/files/` blob-storage redirect host for presigned archive
downloads only).

## Quarterly Edition Discovery and Retry Reuse

Each quarterly PNDS release is published under a distinct Socrata file view titled
`Provider Network Data: YYYY Quarter N`.

1. **Dynamic discovery** — a fresh capture root (`root_run_id`) queries the
   Socrata catalog API for file views matching `Provider Network Data: YYYY Quarter N`,
   selects the newest unambiguous quarter, fetches `/api/views/<view_id>.json`, and
   freezes `{view_id, title, quarter_year, blob_id, blob_filename, blob_size, rows_updated_at}`
   in `edition.json`. Stale dataset description prose is ignored.
2. **Quarter integrity** — every retained CSV row is checked against the `QuarterYear`
   column (`Quarter N YYYY`). Capture fails closed if retained rows carry mixed
   quarters or disagree with the frozen view title.
3. **Resumable archive transfer** — the quarterly ZIP is downloaded once with
   HTTP `Range` resume validated against the frozen `blob_id` ETag and exact
   `blobFileSize`. Publisher `401`/`403` responses terminate immediately as a hold.
4. **Deflate64 streaming** — quarterly PNDS ZIP members use Deflate64 (compression
   method 9), which Python's standard `zipfile` cannot decompress. The importer
   streams `OpenDataProviders*.csv` and optional `OpenDataAncillary*.csv` directly
   through Info-ZIP `unzip -p` without writing the multi-gigabyte uncompressed CSV
   members to disk, storing only gzip-compressed filtered extracts and receipts.
5. **Retry vs. refresh** — `capture_id` is derived from `[SOURCE_ID, ADAPTER_ID, root_run_id]`.
   Retrying the same `root_run_id` reuses `complete.json`, verified filtered
   extracts, or the verified downloaded archive without re-downloading bytes. A new
   `root_run_id` resolves the latest published quarter and downloads fresh. After
   publication and verification, operators may remove `archive/source.zip` while
   keeping the compact filtered extracts and receipts.

## Full-Triple Selector Rule

PNDS submitter codes (`PNDSID`) alone do not uniquely identify a network. Every
emitted network `Organization` is selected strictly by the explicit triple:

`(PNDSID, verbatim PlanName, active indicator column == "1")`

Selectors are never merged automatically. Initial active selector groups cover:

- **EmblemHealth (HIP)** — `0050` (`Health Insurance Plan of Greater New York, Inc.`),
  12 active indicator triples (Commercial MCO, Non-MCO Medical 1, Non-MCO Dental 1,
  NYSOH Medical Networks 1–4, Essential Plan Plus, Medicaid, CHP, HARP, Medicaid Advantage).
- **Healthfirst NY** — `0052` (`Healthfirst Health Plan, Inc. / Healthfirst PHSP, Inc.`),
  8 active indicator triples (Commercial MCO, NYSOH Medical Network 1, Essential Plan Plus,
  Medicaid, CHP, HARP, MAP, Partial Capitation).
- **MetroPlus NY** — `0066` (`MetroPlus Health Plan, Inc.`), 8 active indicator triples,
  plus `0095` (`MetroPlus Health Plan, Inc. (HIV/SNP)`, `HIVSNPIndicator`).
- **MetLife Dental NY** — `0065` (`Met Life/ Metropolitian Life Insurance Company: PDP Plus`,
  `NonMCODentalIndicator1`) and `0192` (`Met Life/ Metropolitian Life Insurance Company: DHMO`,
  `NonMCODentalIndicator1`), preserving the publisher's verbatim `PlanName` text.
- **Wellfleet New York: MagnaCare** — `0169` (`Wellfleet New York Insurance Company: MagnaCare`,
  `NonMCOMedicalIndicator1`).

Unmapped rows retained for audit transparency without emitting FHIR resources:

- `0262` (`Metropolitan Life Insurance Company`) — retained in the filtered extract
  and counted in the capture receipt and proof, but emits zero networks,
  practitioners, locations, or memberships because it carries no active product
  indicator.

Additional NY plans can be enabled by adding explicit rows to `EMITTED_SELECTORS`
in `process/nysdoh_pnds_directory_contract.py`.

## Resource Semantics

- **Network `Organization`** (`plannet-Network`, type `ntwk`): one per active emitted
  selector carrying verbatim `PNDSID`, `PlanName`, indicator column, selector key,
  and payer-group identifiers.
- **`Location`** (`plannet-Location`): keyed by the SHA-256 of normalized
  `(suite, street, city, state, zip5)` with `"NA"` suite sentinels stripped. Carries
  `SiteName`, formatted 10-digit phone, finite non-zero coordinates, and wheelchair
  accessibility. `SiteNPI` is emitted only as a `Location` identifier
  (`urn:nysdoh:pnds:site-npi`) when it passes strict CMS NPI validation and is never
  used as a `Practitioner`.
- **`Practitioner`** (`plannet-Practitioner`): emitted from `OpenDataProviders` only
  when `NationalProviderID` passes 10-digit CMS range (`1000000000`–`2999999999`) and
  Luhn (`80840` prefix) validation. Empty, placeholder (`9999999999`), out-of-range,
  and bad-checksum values are dropped and counted by reason.
- **`PractitionerRole`** (`plannet-PractitionerRole`): one per valid `(NPI, Location)`
  pair with one `network-reference` extension per matching selector triple, raw PNDS
  specialty codes under `urn:nysdoh:pnds:specialty` (no NUCC mapping), observation
  `period` covering the calendar quarter, and selector provenance extensions.
- **Institutional `Organization` and `OrganizationAffiliation`**: emitted from
  `OpenDataAncillary` (and optionally for Type-2 organization NPIs supplied via
  `organization_npis`) using the same strict NPI check and shared `Location` keys,
  preserving optional `PFI`, facility license numbers, `DesignatedService`, and
  `Service1..25` codes.
