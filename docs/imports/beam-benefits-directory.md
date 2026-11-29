# Beam Benefits Dental Provider Directory

This importer acquires the public Beam Benefits dental provider directory
(`https://api.beambenefits.com/providers/api/v1/practices/dentists_search`)
and normalizes it into the `M5` FHIR resource surface (`Location`,
`Organization`, `OrganizationAffiliation`, `Practitioner`, `PractitionerRole`).

## Adaptive Minimal-Request Capture

The public search endpoint accepts a 5-digit ZIP code and an integer radius
(`1..50` miles), returning practices sorted strictly ascending by
`distance_away` up to a server cap of `min(100 practices, 750 access_points)`
together with `meta.total_practices`.

To capture all 33,791 U.S. Census 2024 ZCTAs (50 states, DC, Puerto Rico, and
Guam) with minimal origin load:

1. **Offline ZCTA universe and density initialization** — loads packaged U.S.
   Census 2024 ZCTA centroids and polygon areas (`support/zip/census-zcta-2024.tsv.gz`),
   computes a polygon-extent drift bound per ZCTA, and selects a
   density-informed starting radius (`50` miles in frontier areas down to `1`
   mile in dense urban cores) so metropolitan areas do not issue slow large-radius
   searches.
2. **Greedy set cover with inner-disk cap credit** — each uncapped query
   certifies every ZCTA inside its polygon-extent-bounded disk. When a query
   hits the server cap with maximum returned distance `d_max > 0`, every
   practice strictly inside `d_max` is complete and certifies its corresponding
   inner disk; the planner then predicts the next uncapped radius in one step
   for surrounding uncovered ZCTAs.
3. **Single-ZIP and large-ZCTA fallback** — if a `radius=1` query ever caps with
   `d_max == 0.0`, the planner splits that ZIP along exact server-side filter
   dimensions (`accepting_new_patients`, `handicap_accessible`,
   `normalized_specialities`, `gender`). ZCTAs whose modeled polygon extent
   exceeds `50` miles are never neighbor-certified; they are probed directly at
   `radius=1` and certified only when same-ZIP observations across the sweep
   empirically verify zero-distance ZIP-centroid indexing (`distance_away == 0.0`
   with zero nonzero same-ZIP distances). If any queryable ZCTA remains
   uncovered or the ZIP-centroid invariant is unverified or violated, capture
   rejects finalization without writing `complete.json`.
4. **Off-plan completeness verification** — after the cover finishes, the
   capture probes a deterministic stratified sample of off-plan ZCTAs at
   `radius=1` and requires zero unseen active `(practice_id, access_point_id)`
   memberships before publishing normalized outputs.

## Pacing, Retries, and Storage

- Requests run serialized over verified HTTPS (direct by default, or through an
  explicitly configured proxy binding) with a 1.0-second minimum interval,
  30-second timeout, bounded retries on transient `5xx`/timeout errors, and an
  immediate publisher hold on `401`, `403`, or `429` responses.
- Raw responses are stored compressed in a capture-scoped SQLite database under
  `<artifact_root>/beam-benefits-directory/<capture_id>/`, keyed by canonical
  request URL and root run ID. Retrying the same root run reuses saved
  responses without re-sending completed queries; a new root run starts a fresh
  capture directory.

## Emitted FHIR Resources

- **Network `Organization`**: one `plannet-Network` organization per observed
  active `beam` network (`beam-network-<network_id>`). Out-of-network markers
  (`network_id == 99` or out-of-network labels) are excluded.
- **`Location`**: one location per unique practice containing at least one
  active access point (`beam-practice-<id>`).
- **`Practitioner`**: one practitioner per valid 10-digit NPI
  (`beam-npi-<npi>`), or a deterministic access-point fallback ID
  (`beam-ap-<id>`) when an NPI is absent or invalid.
- **`PractitionerRole`**: one role per unique `(practitioner, practice)` pair,
  carrying `plannet-network-reference` extensions for every distinct network
  observed at that practice, `newpatients` extensions per network, and
  specialty codings.
