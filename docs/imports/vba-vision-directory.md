# VBA Vision Provider Directory

The `vba-vision-directory` source imports the public Vision Benefits of America (VBA)
provider directory (`https://online.visionbenefits.com/Search/SoloDocs.aspx`) into
canonical Plan-Net `M5` FHIR resources (`Location`, `Organization`,
`OrganizationAffiliation`, `Practitioner`, and `PractitionerRole`).

## Network covered

Vision Benefits of America operates a single unified nationwide vision network
(its former group dental partnership with TruAssure ended November 1, 2026):

- `vba-vision-network` (`vba-vision`): **VBA Vision Network** (managed by
  `vba-vision-payer`, **Vision Benefits of America**)

## Acquisition and normalization flow

1. **Adaptive US ZCTA disk cover**: Covers all 56 U.S. jurisdictions (packaged
   Census 2024 ZCTAs plus VI, AS, and MP territory centroids) with density-informed
   starting radii (`50–400` miles) over the shared US egress proxy pool. Any window
   that hits the upstream `2,000`-row cap or times out shrinks adaptively until
   strictly uncapped. Zero-row windows run a `5,000`-mile liveness check to
   distinguish unmapped ZIP codes from valid zero-provider frontier areas without
   certifying neighbors for unmapped origins.
2. **Off-plan completeness verification**: Probes `40` stratified off-plan U.S.
   ZCTAs at `10` miles after cover completion and fails closed if any returned
   provider or retail entry is absent from the captured set.
3. **Clinician vs. retail classification and deterministic NPPES resolution**:
   Rows carrying a clinician credential (`OD`, `MD`, `DO`) emit `Practitioner` and
   `PractitionerRole` resources with NUCC vision taxonomy codes (`152W00000X` /
   `207W00000X`) and run Stage 2 read-only deterministic vision NPI resolution
   against canonical office address keys and active individual vision NPIs without
   guessing across ambiguous candidates. Rows without a clinician credential emit
   optical retail `Organization`, `Location`, and `OrganizationAffiliation`
   resources, merging onto shared addresses when clinicians and retail centers
   co-locate.
4. **Durable SQLite retention**: Raw HTML windows, deduplicated entries, off-plan
   checks, NPI resolutions, and compressed `M5` resource blocks persist in local
   WAL SQLite under the capture root so retries resume without refetching while
   holding no PostgreSQL locks during HTTP acquisition.
