# First Health multi-network provider directory

The `first-health-directory` source imports all three open public medical PPO networks published on the First Health provider locator (`https://providerlocator.firsthealth.com/LocateProvider`) into canonical Plan-Net `M5` FHIR resources (`Location`, `Organization`, `OrganizationAffiliation`, `Practitioner`, and `PractitionerRole`).

## Networks covered

- `first-health-network-ppo` (`FIRST_HEALTH`, empty client code): **First Health PPO**
- `first-choice-midwest-network-ppo` (`FCOM`): **First Choice of the Midwest PPO**
- `cofinity-network-ppo` (`COFI`): **Cofinity PPO**
- Managing payer: `first-health-payer` (**First Health**)

## Request optimization and 50-egress acquisition flow

1. **Whole-state unbounded pagination without county splitting**: Enumerates all US jurisdictions once via `POST /LocateProvider/GetState`, then probes page 0 for every `(network, state)` slice under `LocationType=-1` (`All`) and immediately persists page-0 cards without double-fetching. Avoiding county partitioning eliminates thousands of county probes, eliminates virtual-provider duplication across counties, and eliminates unmapped-county gaps.
2. **Minimal session-state transitions and large contiguous chunks**: Worker sessions bind round-robin across all routes in the shared US proxy pool (2 persistent keep-alive worker sessions per route up to 100 concurrent slots / 150 req/s adaptive AIMD ceiling). `SaveRefineRequestToSession` runs only on session initialization or network switches; state switches within a network issue a single `SaveSearchRequestToSession` POST, and workers sweep contiguous 250-page chunks interleaved largest-first across states.
3. **Global cross-network detail deduplication**: Fetches `POST /LocateProvider/GetDetailedProviderInfo` at most once per unique `ProviderNumber` across all three networks, all jurisdictions, and all office locations to retrieve Luhn-validated 10-digit NPIs, provider type, gender, accepting-new-patients status, medical licenses, board certifications, county, fax, email, and ADA accessibility.
4. **Stratified multi-network off-plan verification**: Probes 16 stratified U.S. ZCTAs spanning First Health, First Choice of the Midwest, and Cofinity via 5-mile radius queries and verifies membership via indexed SQLite lookups.
5. **Compact blob-free SQLite checkpointing and bounded-RAM normalization**: Stores cryptographic SHA-256 digests and structured parsed records (without raw HTML blobs), batches writes with periodic WAL checkpoints, and projects Plan-Net `M5` resources via streaming SQLite merge-sort so peak worker memory remains tightly bounded while holding no PostgreSQL locks during HTTP acquisition.
