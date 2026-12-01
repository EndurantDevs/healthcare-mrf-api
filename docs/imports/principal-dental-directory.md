# Principal Dental Provider Directory

This importer acquires the public Principal Dental provider directory
(`https://principal.go2dental.com/member/dental_search/proxlist.cgi`) and
normalizes it into the `M5` FHIR Plan-Net resource surface (`Location`,
`Organization`, `OrganizationAffiliation`, `Practitioner`, `PractitionerRole`).

## Adaptive Minimal-Request Capture

Principal's public search endpoint accepts a 5-digit ZIP code, radius in miles,
`plan_number=9`, and pagination controls (`pagenum`, `pagelimit`). Every
returned provider card includes explicit per-network participation flags
(`ppd_flag`, `fdh_epo_flag`, `pos_flag`, `premier_flag`, `div_flag`,
`dentanet_flag`), inline clinician details (including NPI when supplied,
gender, languages spoken, and accessibility), and inline DSO rollup member
rosters.

To cover all 56 U.S. jurisdictions (33,791 U.S. Census 2024 ZCTAs across the
50 states, DC, Puerto Rico, and Guam plus VI, AS, and MP territory ZIPs) with
minimal origin load:

1. **Returned-origin coordinate validation** — verifies that the server's
   geocoded query origin `(lat, lng)` is genuinely near the requested ZCTA and
   rejects unknown-ZIP fallback coordinates without certifying neighboring ZCTAs.
2. **Density-informed greedy set cover with adaptive shrinking** — starts at
   small radii (`2–10` miles) in urban cores and larger radii (`35–150` miles)
   in rural/frontier zones, automatically shrinking the disk radius if a window
   times out or exceeds `8,000` cards (`4` pages of `2,000`).
3. **Complete multi-page reconciliation** — paginates every non-shrunk window
   across `1..totalpages`, verifying exact card count equality against
   `max_g2dcnt` and constant totals across pages.
4. **Off-plan completeness verification** — probes `60` stratified off-plan
   ZCTAs at `radius=1` after cover completion and fails closed if any returned
   provider-location card or DSO member is absent from the captured dataset.
5. **Retained SQLite durability** — stores compressed raw HTML responses with
   SHA-256 verification under a source-wide lock so retries reuse completed
   origin responses without re-fetching.

## Network Mapping

Each card's explicit flags project into canonical `plannet-Network`
`Organization` resources:

- `principal-network-ppo` — **The Principal Plan Dental Network**
- `principal-network-pos` — **Principal POS Plan** (`pos_flag=Y`)
- `principal-network-fdh-epo` — **First Dental Health EPO** (`fdh_epo_flag` in `1, 2`)
- `principal-network-diversified` — **Diversified Dental Services** (`div_flag` in `1, 2`)
- `principal-network-dentanet` — **DentaNet** (`dentanet_flag` in `1, 2`)

DSO rollup offices also emit practice `Organization` and
`OrganizationAffiliation` resources linked to their locations and active
networks.
