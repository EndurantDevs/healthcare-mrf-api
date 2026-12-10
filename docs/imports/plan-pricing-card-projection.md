# Plan pricing card projection

Release-scoped card and aggregate queries report `plan_pricing_factorized_v4`
for both the v4 and v5 storage formats. V4 stores provider membership,
geography and bounded ZIP2 aggregate packs. V5 stores provider and set
membership factors, frozen geography and exact price and occurrence records.
It intersects those factors for the authorized bindings and requested geography.
Both formats preserve duplicate-sensitive rates, provider counts and ordering.

An omitted `view` with explicit `include_providers=false` prefers the same
aggregate contract and falls back to the existing PTG reader when no supported
ready projection is attached. Explicit `view=full` uses the full PTG reader.
Explicit `view=card` requires a supported ready projection. Readers also
recognize `plan_pricing_factorized_v3` and `plan_pricing_card_v2` attachments.

## Release contract

Before opening its release transaction, the release publisher creates the
idempotent `plan-pricing-projection` control import, ensures the existing
single-job ARQ worker, and polls its durable run. The request contains the
exact physical binding manifest and its digest. The candidate identity binds
that digest to the locked provider relation generation. A retry reuses the
active run or the ready candidate. The publisher waits at most 840 seconds;
if the build is still running, the release stays unpublished and the error
retains the run ID for a later replay. An authenticated operator can look up
one admission or retry across all statuses with `GET /control/v1/imports`,
`importer=plan-pricing-projection` and the exact `idempotency_key`. The reply
contains at most one run and echoes both applied filters.

For an admitted v5 run with a pending initial delivery, the exact-key lookup,
`GET /control/v1/imports/<run_id>`, or an exact request replay can complete
that delivery using the original run ID and ARQ job ID. A concurrent observer
sees the committed run while another controller is delivering or canceling it.
Ordinary status listings and lookups of earlier projection contracts only
report the existing delivery state.

Release-triggered builds require `HLTHPRT_PLAN_PRICING_WORK_LIMITS` on the
control service and its projection worker. Supply one JSON object with four
positive integers. `code_membership_probes` and `projection_membership_probes`
limit the provider memberships visited for one billing code and across the
build. `code_member_cells` and `projection_member_cells` bound the resulting
provider-and-ZIP rows before taxonomy filtering. Each per-code limit must fit
within its corresponding total. Use measured limits for the target workload.
An absent setting keeps release-triggered admission disabled.

To build a named v5 generation, the producer requests
`projection_contract=plan_pricing_factorized_v5`. The admitted single-job
worker requires its pricing publication connection and
`HLTHPRT_PLAN_PRICING_FACTOR_LIMITS`. Set each field below to a positive integer.

| Field | Work measured |
| --- | --- |
| `source_occurrences` | Logical rate occurrences across every selected billing code and binding, including aliases. |
| `factor_edges` | Entries in the provider and set membership representations across bindings. |
| `candidate_bytes` | Candidate storage and bounded working allocations, in bytes. |
| `prewarm_edges` | Membership entries and geographic rows visited while ranking prewarm shapes. |

The control service also requires `HLTHPRT_PLAN_PRICING_MIN_FREE_BYTES`
before admitting a new v5 build or retry. Set it to the site's measured
peak working space plus operating reserve. The control process's temporary
directory must report free space for the filesystem used by the build and
database. When available bytes reach or fall below the threshold, the API
returns HTTP 503 with `Retry-After` before inserting a run or enqueuing a
worker. Competing builds use the same pricing slot. Previously admitted
requests still return their original run. The dedicated publisher connects to
the control primary endpoint and database with its own login. It uses TLS
options from the publisher DSN. For each option set on both connections, the
control primary DSN takes precedence.

The importer registry exposes `active_cancel_when` for release-triggered v5
runs. Clients can offer active cancellation when the run's `triggered_by` and
`params.projection_contract` match those fields. Queued runs continue to use
the existing cancellation endpoint.

Calibrate these limits against complete release builds, the worker resources
and the job deadline. All four apply to the release. A v5 build writes into
its own schema, verifies stored counts and packet checksums, and publishes the
read-only tables and ready receipt in one transaction. A canceled build rolls
back that transaction. A retry authenticates the binding scope before reusing
the generation. The dedicated transaction disables parallel query scans and
allows at most two parallel maintenance workers. It caps `work_mem` at 12 MiB
and `maintenance_work_mem` at 64 MiB while respecting stricter database
settings. Deploy compatible readers before attaching v5 receipts.

The builder uses a repeatable-read transaction and holds access-share locks on
the provider, taxonomy, address, ZIP, and geo-assurance relations. It requires
the active geo-assurance signature, reads only sealed in-network bindings, and
normalizes inferred taxonomy eligibility with trimmed uppercase codes, matching
the full reader while retaining original provider fragments. The v4 builder
writes the following records in one database transaction.

- one durable provider-set membership dimension;
- one frozen provider fragment per assured NPI and ZIP cell;
- one exact, cost-indexed rate profile per code, binding, and provider set;
- exact aggregate ZIP records compressed into bounded ZIP2 packs; and
- a bounded, deterministic top-768 prewarm index plus count, byte, payload,
  logical-content, and build-time receipts.

Aggregate construction preserves duplicate source/atom multiplicity, unions
providers distinctly across overlapping sets and bindings, and computes an
exact weighted median. Pack payloads carry their decoded-length and SHA-256
frame receipt; PostgreSQL independently constrains the stored payload SHA and
size. The builder streams every stored pack back before sealing and validates
its frame, decoded length, key, entry count, logical digest, and candidate
totals. A declared byte count cannot make an invalid candidate ready.

Ready candidates and child fragments have database mutation and truncate
guards; the ready transition also verifies row and byte counts. The publisher
re-reads the ready candidate before atomically placing its
receipt in the serving revision manifest. A request accepts the link only when
the candidate is still ready and its contract, binding digest, provider
signature, and content digest match that immutable receipt. Current-release
replay attaches the same receipt without rebuilding or replacing it.

ZIP centroids are the cell catalog. A bounding-box index reduces a radius to at
most 512 ZIP cells. Packed aggregate reads fetch at most 16 ZIP2 packs and 9
MiB, validate and decode them sequentially, and retain only requested cells.
An exhaustive DEV check of all 33,121 catalog cells at the maximum supported
100-mile radius found a worst case of 10 ZIP2 prefixes for the nearest 512
cells, leaving six-prefix headroom. Factorized card reads cap
`offset + limit` at 200 and fail closed if the bounded cost-prefix/tie contract
cannot prove completion.

## Response lanes

Provider cards contain NPI, provider name, credential, primary taxonomy and
specialty, classification, city/state/ZIP, minimum and maximum negotiated
rate, and rate count. The v3 reader combines release-frozen membership and
provider-cell data across bindings, de-duplicates an NPI to its nearest
selected ZIP, and recomputes exact selected-NPI rates. Aggregate rows contain
ZIP cell, distinct provider count, duplicate-sensitive rate count, and
minimum/median/maximum negotiated rate; even-sized populations use the mean of
the two middle rates. Empty bounded geography is reported explicitly as
`no_match_in_radius`.

The projection supports exact ZIP and coordinate/radius geography. For
provider cards, city/state, unverified-address display, non-cost ordering, and
other incompatible filters are rejected. With `include_providers=false`,
filters not represented by the selected card or omitted-view projection retain
the existing aggregate reader so their semantics do not change. Explicit
`view=full&include_providers=false` always retains that reader.

## Cold-path attribution and cache boundary

The old full-view miss is query-bound. On the valid 32,000-address synthetic
fixture, the original membership join took 30.01 seconds directly (39.35
seconds under `EXPLAIN`) and accumulated about 2.8 million shared-buffer hits;
JSON serialization of its 113 KiB response took 1.75 ms. The correlated
snapshot-key probe removed repeated scope scans. Across 32 nationally
distributed dense, medium, sparse, and zero shapes, ordered parity was 32/32;
direct execution p95 changed from 941.751 ms to 62.812 ms and max from
1,013.389 ms to 69.644 ms.

The old warm effect is not a release-agnostic response cache. Full provider
expansion uses a process-local 1,024-entry/32 MiB selection LRU with no TTL. Its key
includes the immutable shared snapshot key, snapshot ID, code rows, full
request arguments, network identity, order, and target count, so a republished
release cannot reuse the prior release's entry. ZIP-radius rows have a separate
24-hour process cache and contain only ZIP geography.

The durable `plan-pricing-prewarm` control import validates the exact current
release, serving revision, ready projection, and named projection contract.
For v3 it reads the sealed bounded prewarm index by `shape_rank`; v2 alone
retains the legacy aggregate-table ranking. V3 shape identities are part of
the projection logical digest, and no partial v3 aggregates are written into
the legacy table. Ranking is the deterministic top 768 by `provider_count
DESC, code_system, code, geo_cell`. The API Layer fleet budget is 3,584
entries/448 MiB, with 512
entries/64 MiB reserved for release overlap. The observed four current
published serving plans therefore receive at most 768 entries/96 MiB each.
Here `provider_count` means immutable provider-set member density: it is a
supply-side heuristic, not enrollee population or observed request demand.
Future enrollee or request-density inputs require a separate privacy-reviewed
contract.

The predeployment read-only DEV measurement found four current published
serving plan releases and zero projection-ready releases because the projection
relation was not yet deployed. Redis reported 54.41 MiB used, 71.04 MiB peak,
a 16 GiB maximum with `noeviction`, and a 24 GiB pod limit. These observations
bound the four-plan activation decision; they are not postdeployment projection
readiness evidence.

The worker excludes unscoped E&M codes 99202–99215 and sends the remaining
shapes to API Layer's signed internal `GET
/internal/v1/plan-pricing/prewarm` endpoint. That endpoint applies the normal
default/full pricing contract with `view` and `include_providers` omitted. The
worker requires a dedicated API Layer prewarm bearer credential; the Import
Control token is not accepted. Every response must retain the exact
release and serving revision and prove the shared write with
`stored_shared=true`, a cache-key digest, and positive payload byte count. Each
request pins `zip_radius_miles=25` and `limit=3` to the acceptance key template.
Healthcare also returns the serving revision's canonical UTC
`serving_revision_published_at`; API Layer uses it with the revision ID as the
monotonic activation fence. A fifth distinct authoritative plan is reported as
the partial-receipt error `prewarm_capacity_exceeded`, without treating it as a
successful warm.
Concurrency is bounded at eight. Its durable
complete or partial receipt records the ranking semantics, cap, shape digest,
counts, and stable error classes, so replay is idempotent and auditable without
storing response bodies. Card and aggregate reads continue to use the complete
database projection and do not depend on prewarm state.

## Synthetic PostgreSQL receipt

The measurement receipt is
[`docs/research/plan_pricing_card_projection_benchmark_20260825.json`](../research/plan_pricing_card_projection_benchmark_20260825.json).
That receipt records the original `plan_pricing_card_v1` lookup layout; it is
performance evidence only, not proof of the v3 factorized build contract.
It used native arm64 PostgreSQL 18.2, 342,500 realistic card fragments, 13,700
aggregate fragments, and a 33,179-row ZIP centroid catalog. The timed dense
queries selected 151–199 cells and exercised the final nearest-cell NPI
de-duplication query. Each lane used 100 previously unqueried code-by-ZIP shapes
(20 codes by five nearby anchors) plus an immediate paired repeat in one
long-lived process and connection pool.

Card unseen-shape total p99 was 9.330 ms with a 46.435 ms maximum (9,224
bytes); its paired-repeat p99 was 9.102 ms. Aggregate unseen-shape p99 was
2.268 ms with a 2.276 ms maximum (4,125 bytes); its paired-repeat p99 was 1.891
ms. The card/aggregate tables occupied 416,849,920 and 7,946,240 bytes. These
are component results through release resolution, cell selection, fragment
fetch, envelope assembly, and serialization; they do not stand in for
end-to-end acceptance. Before v3 attachment, the largest real release must
prove v2/v3 response parity, peak RSS below the worker envelope with margin,
storage and WAL volume, transaction/build duration, interruption rollback with
zero residue, and at least 60 unseen origin requests with p99 at or below 70
ms. Migration and exact new API/worker readiness must precede v3 attachment:
old pods interpret an attached v3 candidate as an empty v2 projection, so
rollback to old code is unsafe after the first v3 attachment.

`endurant-provenance:v7:1665272cdeb7b2f7db4facac2ebeb30cfb8df044443d63534976508d2396b130`
