# Provider Directory FHIR Import

`provider-directory-fhir` imports payer Provider Directory FHIR source metadata,
capability probes, and FHIR resources. It is meant to complement MRF/PTG price data with
FHIR directory data exposed by CMS-regulated payers.

Maintained endpoint support and configuration are listed in
[Provider Directory Endpoint Support](provider-directory-endpoint-support.md).
That generated matrix is deliberately separate from current runtime and import
status, which is recorded in the endpoint-acquisition campaign report.

Stale-row cleanup defaults to off for manual resource imports and the
`monthly-full` preset. Enable it explicitly with `--stale-cleanup` when a
completed source/resource scan supplies the required seen-row evidence.
This option does not retire immutable editions or their retained inputs.

## Issued Source command lifecycle

Protected Source work requires the deployment's issued transaction factory.
Starting the ordinary command or registered worker alone does not create that
authority. The authorized launcher must bind the existing
`bind_generic_source_transaction_factory` context around startup, the command or
worker jobs, and shutdown. It must use separately issued publisher credentials,
the verified role policy and runtime manifest; ordinary database credentials are
not a fallback.

Retained ordinary acquisition and control operations use the configured Builder
role's native delegation model.
Enrollment validates the complete admitted role
graph, exact table and column grants, callable custody and privilege boundaries.
Required preparation-role memberships retain only the existing Builder
capability. Immutable Source payload writes still require the separately issued
Source Publisher and Owner; a legacy catalog observation issues no authority.

Before native-input registration and signed CMS preparation, the canonical
`address_archive_v2` table must be enrolled under the declared Source Owner,
with only SELECT access for ordinary runtime roles. Preserve its exact native
OID, data and ALWAYS mutation guard; the common publication transaction merges
prepared archive rows under that Owner. Source preflight refuses an archive
owned by another role.

A command launcher reuses the existing Click parser by invoking
`provider_directory_fhir.main(arguments, standalone_mode=False, obj={
"provider_directory_operation_runner": issued_operation_runner})`.
The runner receives the original command callable and its normalized options,
and awaits that command inside the issued factory context. This preserves all
public options and admission checks. The command examples below describe those
forwarded options; they require that authorized launcher context rather than an
unbound standalone invocation. A worker launcher must select the actual
`process.ProviderDirectoryFHIR` settings and keep the same factory context across
its complete lifecycle, without holding one physical transaction across jobs.

Resource-acquisition API and scheduled launches require a native stored-job admission for
the exact Provider Directory importer, queue, function and enqueue ID. That
server-held capability selects the fixed Source worker purpose and immutable
paired image; serialized request fields cannot select its credentials or
command. Set `HLTHPRT_PROVIDER_DIRECTORY_SOURCE_WORKER_IMAGE` to the immutable
FHIR Source image. When that setting is absent, the existing
`HLTHPRT_REFERENCE_SOURCE_WORKER_IMAGE` remains the fallback. An explicitly empty
or invalid FHIR image setting refuses admission; it does not use the fallback.
The FHIR setting does not change the reference worker's image selection.
For a retained candidate that must resume with a newly issued producer, the
server may configure `HLTHPRT_PROVIDER_DIRECTORY_SOURCE_WORKER_ROUTES_JSON` as
a list of exact `root_run_id`, `source_id`, `endpoint_scope`, immutable `image`,
and `secret_name` records. The launcher verifies the admitted stored run's
failed-parent chain back to that root. Other roots keep the default image and
purpose-scoped secrets; a mismatched run within a configured root is refused.
An explicit `root_run_id: null` selects a fresh-root route for only the exact
singleton source and endpoint. It requires a stored run with no retry parent
and no retry or pagination-root parameters. Other sources retain their default
route; a changed or multiple-source identity containing the configured source
is refused. Fresh routes do not select retained retries by default. An optional
`allow_retained_retries: true` on an acquisition route with `root_run_id: null`
also admits the exact source and endpoint through the existing failed-parent
ancestry checks. The stored retry must carry its native parent and pagination
root; every ancestor must retain the same source and endpoint. Explicit
string-root routes take precedence.

This opt-in selects the current configured immutable executor and Secret for
eligible retained chains; it does not preserve an original launch binding.
Keep an explicit string-root route when a retained chain requires a different
executor. Omission or `false` preserves fresh-only routing. The option is not
accepted on string-root or publication routes. Retained proxy retries keep the
existing policy-binding checks and ancestor cooldowns.
Fresh routed Jobs expose the admitted coordinates in
`healthporta.com/source-id` and `healthporta.com/source-endpoint-scope`
annotations, while keeping `healthporta.com/source-root-run-id` absent. Opted-in
retained retries carry those coordinates plus their actual pagination root in
`healthporta.com/source-root-run-id`; admission policy must allow that exact
source, endpoint, immutable image and Secret combination. Request
fields cannot supply these annotations; admission policy can bind them to the
specific immutable fresh-route image and its runtime Secret.
Publisher secret selectors must name only that exact purpose,
importer and worker class. Missing image configuration or an existing worker
with changed purpose, target or process isolation is refused. The separately
signed CMS Registry launch retains precedence and its own admission boundary.

Non-CMS global Profile follow-ups use the ordinary worker command after the
stored job and existing signed capacity lease are verified. Their complete
execution parameters must match the authenticated preflight request. Set the
optional `HLTHPRT_PROVIDER_DIRECTORY_PROFILE_WORKER_IMAGE` to an immutable
normal-worker image with the matching Profile registry and schema/strategy
versions. An unset or blank value uses `HLTHPRT_WORKER_JOB_IMAGE`. Job creation
and reuse use the same selector; Source-purpose credentials remain excluded.
An exact active Job may be reused after the capacity observation ages, while
current signature/trust and the build deadline remain valid. A new or replacement
Job still requires a fresh observation. The ordinary worker checks registered
selection and runtime capacity. An explicitly dated non-CMS selection uses
the existing v2 proof with both CMS fields null; the date is part of its identity.
When a populated legacy target has no recorded snapshot date, use the existing
guarded initial full swap rather than inferring a date or adopting that target.

An issued isolated-storage manifest keeps ordinary REST acquisition in private
tables. The existing worker closes candidate writes, validates the complete
candidate, and copies verified rows through the Catalog Publisher before changing
the retained-generation and canonical dataset pointers in one transaction.
Acquisition success and source publication are reported separately. Publication
failure leaves the incumbent serving; exact same-job recovery reuses the persisted
candidate and does not fetch it again. API/search readiness still requires the
existing Profile and Address follow-ups and live read verification.

To finish publication after a successful acquisition, use the authenticated
`POST /control/v1/workers/ensure` endpoint with the original run identifier:

```json
{
  "importer": "provider-directory-fhir",
  "run_id": "run_11111111111111111111111111111111",
  "role": "source-publication"
}
```

Publication is disabled by default. To enable it for a specific run, configure
`HLTHPRT_PROVIDER_DIRECTORY_SOURCE_PUBLICATION_ROUTES_JSON` with an exact
`root_run_id`, `source_id`, `endpoint_scope`, immutable `image`, and `secret_name`
route. Its field format matches the acquisition routes above, but publication
routes require a string root identifier; fresh-root routes with a null root are
refused. The stored run must have succeeded without an error, retain one
unchanged candidate handoff and its acquisition attempt, and report
`source_publication.state=incomplete`. The original acquisition Job and Pods must
be stopped before the separate publication Job can start.

For a completed fresh named acquisition with no exact publication route, set
`HLTHPRT_PROVIDER_DIRECTORY_NAMED_EDITION_PUBLISHER_SECRET` on the server to
`secret-name:CONNECTION_DSN`. The worker reads the connection from that Secret
key through an environment variable of the same name. Use the key expected by
the publication worker. The edition Secret must be separate from acquisition,
publication-route and proxy credentials. The server matches the fresh
acquisition route by source and endpoint and retains its image, source
credentials and proxy policy. Retried acquisitions and legacy handoffs require
an exact publication route. Enabling this route requires a publication worker
that supports named handoffs.

Admission reads the native run under its existing action fence and preserves
the original run, queue-job identity, candidate and producer. The server selects
the fixed `fhir-source-worker publish` command and supplies
`HLTHPRT_PROVIDER_DIRECTORY_SOURCE_PUBLICATION_HANDOFF_SHA256` and
`HLTHPRT_PROVIDER_DIRECTORY_SOURCE_PUBLICATION_ATTEMPT_ID` from the stored proof.
The request cannot supply an image, credentials, command or replacement proof.
The Source worker must independently verify its executor and original-producer
manifests and retained data before publishing. Repeated ensure requests reuse a
matching active publication Job; while publication remains incomplete, a terminal
publication Job may be replaced without deleting the original acquisition Job.
An accepted ensure response is
worker-launch evidence; publication and downstream readiness require their own
completed receipts and verification.

This isolated route requires deferred typed materialization and disables direct
artifact publication, bulk export, and `publish_source_dataset_only`. The legacy
source-only option below retains its separate issued-storage contract.

The boolean task parameter `publish_source_dataset_only=true` selects a
single-source REST refresh under that issued factory. It requires
`import_resources=true`, `defer_typed_materialization=true`,
`publish_artifacts=false` and `bulk_export=false`. The source must use the
ordinary REST connector; specialized connectors and CMS preparation keep their
existing contracts. The default remains false. A successful request validates
the complete candidate, atomically publishes its Source dataset, and returns the
exact `dataset_followup` descriptor. Missing follow-up identity fails the request.

The descriptor supports a separate `address_overlay` follow-up and then the
ordinary partial Address job. The overlay reads the issued immutable Source
through bounded COPY into private scratch tables, completes indexes and
set-based parity checks, and uses the existing atomic artifact publication.
Source metadata locks remain held by the ordinary committing transaction, so a
concurrent source refresh cannot invalidate its selected dataset during cutover.
The partial Address job retains the same source fence through its own commit.
Other sources remain available while that replacement is prepared.

Several publications can share one overlay run and one partial Address job.
Both requests then replace the single-source follow-up markers with
`provider_directory_dataset_followup_publications`, a list sorted by source with
the source, endpoint, dataset, dataset hash and publishing run of each member.
The refresh entries also name the overlay run. Every member dataset must be
stored in its own named edition and must still be current. One superseded member
stops the whole run before it changes a served table, and the caller repeats the
members one by one. The overlay result lists every published source; the refresh
result lists its members in `partial_provider_directory_publications`.

Ordinary nearby-provider queries keep page results, totals, late metadata reads
and response encoding inside one authenticated read-only snapshot. Publication
waits for that request's serving-table locks; the next request can then use the
replacement. Source publication, Address publication and public search acceptance
remain separate checks. None of these steps creates canonical network aliases.

Source-only publication also returns `dataset_followup.serving_recovery_generation`.
The existing overlay and partial Address follow-ups carry that identifier as
`provider_directory_serving_generation`. Their ordinary publication transactions
retain the previous heaps and indexes and append a fixed native recovery journal.
Complete content receipts are prepared under reader-compatible locks before the
short exclusive cutover. The preparation budget is bounded separately from the
two-second cutover and commit budget; it is not an expected refresh duration.

An authorized Import Control `provider-directory-fhir` run can request recovery
with exactly these parameters:

```json
{
  "provider_directory_serving_operation": "recover",
  "provider_directory_serving_generation": "6b75740a-7c8a-556a-8e3c-21a9718c88f1",
  "source_ids": ["source_example"]
}
```

Use the actual identifier and source returned by the completed publication.
Recovery restores the verified previous serving heaps while advancing the Address
generation. The latest acquired Source dataset stays current and immutable.
The result reports `serving_recovery`, without scheduling another forward
`dataset_followup`. Repeating the same recovery resolves its committed result;
changing its parameters is refused. Unrelated serving or Source changes also
refuse recovery. Existing populated common-receipt guards still apply: the
generic overlay does not supply the attested Profile delta required by that path.

## Support Documentation Lifecycle

Keep these authorities separate when reviewing Provider Directory coverage:

- Configured support, access and registration requirements, review date, and
  resource selection live in the
  [acquisition manifest](../../specs/provider_directory_endpoint_acquisition_manifest.json)
  and its [generated support matrix](provider-directory-endpoint-support.md).
  `acquisition-configured` or `externally-supported` means an implementation
  path is maintained; it does not mean that a live endpoint or current dataset
  has been verified. `probe-only` means that no resource acquisition is
  configured. Cataloged sources marked `shared_backend_unverified`,
  `provider_directory_coverage_mode=probe_only`, or an explicit empty
  `provider_directory_fully_enumerable_resources` list are fail-closed before
  generic resource acquisition, even after a successful capability probe or a
  caller supplies broad resource names. They remain eligible for cataloging and
  capability probing. Explicit targeted-query paths retain their own constraints
  and are not a way to enable a generic crawl.
- The generated matrix's [Current Published Dataset Audit](../../specs/provider_directory_current_dataset_audit.json)
  is a dated operational record, not an acquisition capability or a
  downstream-serving assertion.
  `Current published` therefore does not establish a terminal campaign,
  derived artifact promotion, unified-address refresh, or API evidence.
  Conversely, `Snapshot-ready` is the separately reviewed readiness state in
  the verification snapshot. `Not proven` and `Contract/live mismatch` are
  explicit reasons not to infer downstream readiness from a current dataset.
- Known non-importable coverage is maintained in the [blocker registry](../../specs/provider_directory_blocker_registry.json).
  Its required access, registration flag, operational state, review date, and
  primary evidence are rendered in the matrix as `Not supported`. The registry
  also records the non-runnable acquisition method, documented resource scope,
  absence of a confirmed canonical base, and absence of terminal campaign
  verification so those facts are explicit rather than inferred. Do not turn
  an unresolved discovery gap into a supported source without current primary
  evidence.
- Live evidence is maintained in the [verification snapshot](../../specs/provider_directory_endpoint_verification.json).
  The campaign report is the untracked runtime observation; the snapshot is
  the tracked terminal proof and downstream-readiness record. A newer active
  run can supersede older proof, so do not read configured support as live
  verification. Each terminal record stores the fingerprint of its manifest entry.
  Endpoint, resource, or import parameter changes supersede only that
  source's proof; support-note edits do not invalidate evidence for an
  unchanged acquisition contract. `publication_readiness` is deliberately
  independent: a terminal source acquisition does not establish that a derived
  dataset was promoted, addresses were keyed or overlaid, the unified refresh
  completed, or the API has been verified. The normal terminal-proof updater
  retains the latest reviewed readiness record until a downstream audit updates
  it.

The manifest also carries the documentation freshness policy. The generated
matrix shows when each catalog confirmation, source review, and current
terminal proof expires. Its `Resource completion` column is separate from the
run's terminal status: `Succeeded` without structured evidence is not presented
as proof that every configured resource completed. CI rejects expired evidence,
invalid source IDs or canonical bases, unsupported resource names, and
classification/method contradictions. The `Derived artifacts` and `Unified/API
readiness` columns are separate from both acquisition fields; `Promoted` and
`Pending Verification` must never be read as API-ready, and `Stale` must never
be read as a failure of the historical source acquisition.

Canonical endpoint identity is transport identity, not product identity. A
shared canonical base can have multiple source aliases, but published evidence
must retain the source ID and its plan/product provenance. Do not merge aliases
into one product result solely because they share a base or a physical dataset.

Use this sequence for a campaign or documentation review:

1. Validate the manifest without starting runs:

   ```bash
   ./.venv/bin/python scripts/research/provider_directory_endpoint_acquisition_cli.py \
     --validate-only
   ```

2. Emit the exact operator plan for the selected entry. This CLI does not create
   or resume live runs:

   ```bash
   ./.venv/bin/python scripts/research/provider_directory_endpoint_acquisition_cli.py \
     --entry "$ENTRY_ID" \
     --output /tmp/provider-directory-operator-plan.json
   ```

   After the authorized operator workflow completes, verify its credential-free
   result and write an updater-compatible report:

   ```bash
   ./.venv/bin/python scripts/research/provider_directory_endpoint_acquisition_cli.py \
     --entry "$ENTRY_ID" \
     --operator-input /path/to/operator-input.json \
     --output reports/provider-directory-endpoint-acquisition/report.json \
     --verification-report
   ```

3. After the report is eligible for verification, update the snapshot and
   regenerate the matrix together. Use the report's `verification_update.argv`
   when it names a non-default report path:

   ```bash
   ./.venv/bin/python scripts/update_provider_directory_verification.py \
     --report reports/provider-directory-endpoint-acquisition/report.json \
     --environment mrf-dev
   ```

   The updater rejects stale reports, campaign or manifest mismatches, and
   terminal labels backed by nonterminal runs. Never hand-edit the generated
   matrix. Add independently reviewed downstream readiness only through the
   controlled `publication_readiness` fields in the verification snapshot, then
   regenerate the matrix.

4. Check for drift before review. This is also the [CI drift check](../../.github/workflows/ci.yml):

   ```bash
   ./.venv/bin/python scripts/generate_provider_directory_support_docs.py \
     --check
   ```

   The focused documentation workflow tests cover the local links and these
   lifecycle anchors; the CI job runs them with the other Provider Directory
   checks.

5. After artifact publication and the unified refresh, verify current source
   evidence through the client-facing API contract. The harness checks exact
   source provenance on provider detail and phone-match responses, defaults to
   the 40 ms API latency SLO, and exits nonzero when a maintained acquisition
   source has no current evidence or fails an API check:

   ```bash
   PROVIDER_DIRECTORY_API_BASE_URL="$HEALTHPORTA_API_BASE_URL" \
   PROVIDER_DIRECTORY_API_BEARER_TOKEN="$HEALTHPORTA_API_TOKEN" \
   ./.venv/bin/python scripts/research/provider_directory_api_evidence_harness.py \
     --max-sources 200
   ```

   Use `--data-only` when API credentials are intentionally unavailable. This
   still fails maintained acquisition sources that have no current overlay
   evidence; it skips only the HTTP checks. Use `--api-latency-slo-ms 0` only
   for diagnostics where latency enforcement is deliberately disabled.

### Manual reviewed current-version subset sources

An entry classified as `manual_acquisition` is reviewed acquisition input, not
a generally runnable catalog source. It remains outside scheduled refreshes,
the generic campaign launcher, the control API, and Profile publication. Its
`manual_current_version_census` block pins one exact versioned proof and
strategy profile,
all seven resource families, credential-free start URLs, server-issued opaque
continuation strategy, expected non-empty collections, campaign, completion
scopes, and page count. The operator supplies one exclusive `_lastUpdated`
cutoff at launch; a cutoff is never persisted in the manifest.

The contract declares `server-issued-traversal-subset` for every reviewed
resource family. It follows only a validated source-issued next link and treats
`_getpagesoffset` as a logical offset that must advance by exactly the reviewed
page count. Sparse and empty pages remain valid while a next link exists. A
resource terminates successfully only when the source returns no next link.
The legacy stability profile requires equal cutoff-filtered advertised counts.
The historical bounded-drift profile permits only equality or a monotone
decrease of one. The current terminal-window profile permits a monotone
decrease no larger than the smaller of twenty logical pages or one percent of
the pre-count rounded up to a whole resource. It additionally requires the
original pre-count to fall inside the inclusive terminal logical window, so an
early `source_no_next` remains a
terminal failure even when its count change is numerically small. Any increase
or an over-bound decrease remains terminal.
The proof records advertised, returned unique, and exact deficit counts; it has
a profile-bound threshold and requires returned unique to be no greater than
advertised. Existing v3 and v4 proofs retain their original byte identity and
rules; they are never reinterpreted under the terminal-window profile. Even a
zero final deficit remains subset evidence under this reviewed campaign.
Absence from the returned subset is unknown, not evidence that a
provider-directory resource does not exist.

Each reviewed current-version request has one fixed transport policy: at most
three attempts against the identical URL, with redirects disabled and encoded
query bytes preserved. Only transport failures and HTTP 500, 502, 503, or 504
and HTTP 423 are retried. HTTP 429 returns durable defer metadata; HTTP 410,
authentication and other client responses, and semantic failures in an HTTP
200 response stop immediately. Retry waits target one and two seconds of
cumulative sleeping, within a strict three-second wait budget. Request time is
not charged to that wait budget, so a slow request can still use the remaining
bounded attempts. A valid delta-seconds or HTTP-date `Retry-After` can extend a
wait only when it is no more than three seconds and still fits that budget. A
longer boundary stops inline retries and is returned as durable retry metadata
without truncation or an early request. This schedule has no environment or
CLI override. A recovered response clears prior transient diagnostics, while
an exhausted response records one final redacted diagnostic with aggregate
request elapsed time and the number of requests actually reissued.

Each completed acquisition retains sealed, token-inclusive replay commitments that
prove its source-issued continuation chain. A separate completion
proof binds continuation query shape and offset geometry, ordered raw acquired
resource hashes, transport-neutral projected content hashes, and dataset
counts and hashes without retaining URLs, tokens, or root identifiers. Every
new campaign uses the immutable one-root policy. One successful exhaustive
acquisition is sufficient. A failed root is never accepted as evidence. A
retry-eligible immediate predecessor may be retried under the same root only to
repair its retained checkpoints; otherwise follow the terminal-disposition
procedure below, then start a fresh campaign with a new cutoff, campaign
identity, and root. Publication stays off until the completion proof and the
separate artifact review both pass.

Direct database publication and source-catalog mutations use PostgreSQL
`READ COMMITTED` isolation. The reviewed-subset persistence guards fail closed at other
isolation levels so a stale transaction snapshot cannot bypass the final
source and sole-alias check.

After the acquisition proof is satisfied, use the separate
[reviewed subset state-sync runbook](provider-directory-reviewed-subset-activation.md)
to review the neutral desired-state evidence and activate the source. The
selector-free state sync is default-off and does not publish a dataset.
If every retained reviewed continuation returns HTTP 410, stop retrying that
root and follow the runbook's selector-free abandonment procedure. The sealed
`acquisition_abandoned` root remains immutable evidence and is never reset or
adopted by a later run; recovery starts from a new root.
If a failed policy-one root instead matches the runbook's exact mixed terminal
shape, use the separate `seal-terminal-root` operation. Do not reinterpret its
frozen outcome. The exact direct-v4 4/3 terminal outcome uses the separate
`seal-direct-v4-terminal-root` operation under its own default-off gate; it
reuses the existing terminal-disposition transaction and does not publish.
The later six-complete/one-HTTP-410 v5 outcome uses the distinct
`seal-direct-v5-http410-root` operation and its own default-off gate. It also
reuses the same transaction and does not retry or publish. Do not reinterpret
any failed root as proof under a different profile; seal it first, then start a
fresh campaign with a new cutoff, campaign identity, and root.

Resolve the single reviewed manual entry from the manifest and freeze one
timezone-aware cutoff for the acquisition:

```bash
MANUAL_ENTRY_JSON="$(jq -cer \
  '[.entries[] | select(.classification == "manual_acquisition")] | if length == 1 then .[0] else error("expected exactly one reviewed manual entry") end' \
  specs/provider_directory_endpoint_acquisition_manifest.json)"
PROVIDER_DIRECTORY_MANUAL_SOURCE_ID="$(jq -r \
  '.source_ids | if length == 1 then .[0] else error("expected one source id") end' \
  <<<"$MANUAL_ENTRY_JSON")"
PROVIDER_DIRECTORY_MANUAL_RESOURCES="$(jq -r '.resources | join(",")' \
  <<<"$MANUAL_ENTRY_JSON")"
PROVIDER_DIRECTORY_MANUAL_PAGE_COUNT="$(jq -r \
  '.manual_current_version_census.page_count' <<<"$MANUAL_ENTRY_JSON")"
PROVIDER_DIRECTORY_CENSUS_CUTOFF="<timezone-aware-ISO-8601-cutoff>"
PROVIDER_DIRECTORY_CENSUS_RUN_ID="<globally-unique-run-id>"
```

Launch the acquisition only from the worker CLI. Do not add a seed database,
retest catalog, supplemental catalog, credentials, bounded limits, concurrent
resource cursors, stale cleanup, or publication flags:

```bash
python main.py start provider-directory-fhir \
  --run-id "$PROVIDER_DIRECTORY_CENSUS_RUN_ID" \
  --acquisition-strategy server-issued-traversal-subset \
  --census-cutoff "$PROVIDER_DIRECTORY_CENSUS_CUTOFF" \
  --source-id "$PROVIDER_DIRECTORY_MANUAL_SOURCE_ID" \
  --resources "$PROVIDER_DIRECTORY_MANUAL_RESOURCES" \
  --import-resources \
  --full-refresh \
  --page-count "$PROVIDER_DIRECTORY_MANUAL_PAGE_COUNT" \
  --resource-limit 0 \
  --page-limit 0 \
  --resource-deadline-seconds 0 \
  --linked-resource-limit 0 \
  --linked-resource-deadline-seconds 0 \
  --stream-batch-size 5000 \
  --source-concurrency 1 \
  --resource-scan-concurrency 1 \
  --no-include-supplemental-catalogs \
  --no-bulk-export \
  --no-stale-cleanup \
  --no-publish-artifacts \
  --no-publish-corroboration \
  --defer-typed-materialization
```

A successful traversal remains non-current and non-published and becomes the
sole validated candidate without twin evidence. A retry-eligible failed
traversal may use one direct retry with `--retry-of-run-id` and
`--pagination-root-run-id` to reuse its exact candidate and completed
checkpoints. It may clear and re-fetch only a resource whose opaque cursor or
terminal census proof is invalid; all other completed resource slices remain
unchanged. If that slice has already been reset and the same logical retry is
continued in a replacement execution, pass
`--no-restart-expired-current-census-slice`; another expired cursor then fails
closed without deleting the retained slice or its proof shards. A terminally
disposed or otherwise ineligible root instead requires a fresh campaign with a
new cutoff, campaign identity, and root. Publication, Profile admission, and
API verification remain separate reviewed operations after the acquisition
proof passes.

## Source

The importer uses the public `provider-directory-db` SQLite catalog by default:

```text
https://raw.githubusercontent.com/hltiunn/provider-directory-db/main/data/provider_directory.db
```

Use `--seed-db-path` to run against a pinned copy during local or dev validation.
The source rows are stored in `provider_directory_source`, while live
CapabilityStatement probe results are stored in `provider_directory_capability`.
Probe parsing accepts UTF-8 BOM-prefixed JSON, because some payer endpoints
return valid FHIR JSON with that prefix. When the catalog stores a resource or
documentation path instead of the real FHIR base, probing also tries bounded
same-host parent bases for paths ending in `/metadata`, a FHIR resource type
such as `/Practitioner`, a resource query such as `/Organization?_format=json`,
a template such as `/fhir/{resource}` or `/providerDirectory/api/R4/[parameters]`,
or `/provider-directory`. If a source row carries an explicit confirmed
metadata URL, that exact URL is probed before guessed `/metadata` candidates.
If a candidate publishes a valid CapabilityStatement, that resolved base is
persisted back to `provider_directory_source.api_base` and used for the same
run's resource fetches.

For a reviewed REST source without metadata, source metadata can explicitly set
`provider_directory_probe_resource` to a supported collection. The probe reuses
the normal credential checks and requests one resource through the shared HTTP
client. Only a valid search Bundle admits the source; no CapabilityStatement is
invented. The collection request and its normal hard deadline honor the resource
timeout floor. Endpoint-only sources retain the base derived from their configured
resource URL. This option does not override census contracts or establish complete
acquisition or publication.

PacificSource full acquisition uses the existing durable checkpoint path. Its
Practitioner and Location collections exceed the non-checkpointed full-refresh
page ceiling; bounded direct fetches do not establish complete acquisition.
Checkpointed scans keep source-issued cursors and do not use that page ceiling.

The importer can also consume a pinned `provider-directory-db`
`retest_results.json` snapshot as a supplemental source list:
`--retest-results-path /path/to/retest_results.json` or
`--retest-results-url https://.../retest_results.json`. This is explicit rather
than enabled by default. It turns `valid`, `valid_non_fhir`, and
`auth_required` retest rows into seed rows, then dedupes after normal source
overrides so richer SQLite seed rows win when the same payer/base is already
represented. `auth_required` retest rows are seeded as credential-gated
Provider Directory candidates, not as immediately importable open endpoints.
Rows with a bad retest classification stay filtered unless a known payer
override or a generic FHIR resource-path normalization can recover a concrete
Provider Directory base. Those recovered rows are still gated by the normal
CapabilityStatement probe before resource import, so dead stale hosts can be
kept in the catalog for audit history without being selected for FHIR resource
fetches.

Source ids are calculated after source-specific URL overrides and generic
resource-path normalization. This keeps equivalent seed rows, such as a payer
portal URL and the confirmed FHIR base, from creating new logical source ids on
future imports.

`monthly-full` also enables supplemental official catalog pages that fill gaps
when `provider-directory-db` has no concrete FHIR base. Currently this includes
AmeriHealth Caritas plan-specific `provider-api` rows from its developer portal,
Contra Costa Health Plan's public Provider Directory API base from its APIs
for Developers page, Health Partners Plans' public Provider Directory FHIR
server, Aetna's credentialed Commercial/Medicare Provider Directory data base,
and the CMS State Medicaid Agency Endpoint Directory CSV. CMS SMA rows
are limited to public rows with a tracked Provider Directory status. Active
rows start with `last_validated_status='catalog_public'`; public rows marked
in development start with `last_validated_status='catalog_in_development'`.
Both forms store resource-specific endpoints when the CSV publishes
`/Practitioner`, `/Organization`, or `/Location` URLs, and remain out of
resource import until the normal live CapabilityStatement probe validates the
source. Source overrides also normalize
HAP/Health Alliance Plan rows to the production base published on HAP's
Provider Directory API page. Catalog parsing derives the FHIR base from the
official page/link instead of hardcoding only the resolved endpoint, then the
normal CapabilityStatement probe still gates resource import.
Contra Costa's page can return HTTP 403 to automated fetches, so the importer
retains the confirmed public metadata base as a fallback source row while still
recording the page-fetch error in supplemental catalog metrics.
Centene/WellCare seed rows can contain the stale generic
`https://fhir.centene.com/provider-directory` base. The importer records that
base as replaced by the official Centene Partner Portal Provider Directory base
`https://iopc-pd.api.centene.com/iopc/pd/fhir/providerdirectory` as a
carrier-level `A6` directory (`InsurancePlan`, `Location`, `Organization`,
`OrganizationAffiliation`, `Practitioner`, and `PractitionerRole`), neutralizing
subsidiary catalog `plan_name` labels while keeping probes and acquisition
gated by live reachability. The official Centene documentation also names
`https://iopc-provider.api.centene.com/iopc/provider/ca/` for California
provider details; it is retained as metadata for follow-up parsing rather than
used as the primary normalized base.
Aetna catalog rows from older public snapshots can point at stale portal or
patient-access bases. The importer normalizes those Medicaid Provider Directory
rows to `https://apif1.aetna.com/fhir/v1/providerdirectory`, then adds a
separate supplemental source for Commercial/Medicare data at
`https://apif1.aetna.com/fhir/v1/providerdirectorydata`. Both bases share the
same secret-backed Aetna OAuth2 credential fallback. When both exact API-base
rules are configured, the exact `providerdirectory` or `providerdirectorydata`
rule wins without merging the sibling path's rule. Resource credentials are
forwarded only below the selected base path, not to every path on
`apif1.aetna.com`.

The Commercial/Medicare source supports the seven Plan-Net resource types other
than `Endpoint`; the live `Endpoint` collection returns 404. Each paged search
starts as one unfiltered stream with `_count=30`. State and `name=aetna`
partitions are not used because they omit blank, non-US, or multi-state
resources. Aetna can return an HTTP-200 `OperationOutcome` above that page size,
so any HTTP-200 `OperationOutcome` is treated as a resource-search error.
Continuation `_page_token` links must remain on the same origin and resource
path, carry only the bounded count and one non-empty token, and cannot replay a
previous token. Commercial paging remains checkpoint-capable, but unbounded
acquisition can use the durable Bulk Data path described below. This is
important because the audited endpoint exposed about 1,414 `InsurancePlan`
rows and roughly 380 million `PractitionerRole` rows.

Cigna's public Provider Directory accepts at most `_count=100` for the
`Practitioner` collection. Requests tested with 200, 500, or 1,000 return an
HTTP-200 search Bundle containing a fatal `OperationOutcome` instead of
Practitioner resources. The maintained acquisition profile therefore keeps
`page_count=100`; Cigna remains sequential REST-pagination bound because it
does not advertise a usable Bulk export and does not provide a reliable Bundle
total for this collection.

The Aetna Medicaid source supports six resources, excluding `HealthcareService` and
`Endpoint`. Its metadata declares
`provider_directory_coverage_mode=targeted` and an empty
`provider_directory_fully_enumerable_resources` list. A generic collection
search is stopped before the request with
`aetna_medicaid_targeted_query_required_npi_or_name_and_location`; an explicit
NPI search or name-plus-location search can still write source/canonical
evidence. Targeted evidence is never eligible to replace the current full
endpoint dataset.
Some retest rows have no concrete API base and no currently confirmed open FHIR
endpoint. Supplemental catalog discovery adds explicit `catalog_blocked` rows
for those cases when there is primary evidence that the endpoint is not
currently importable, for example Puerto Rico Medicaid FFS in the CMS SMA
Endpoint Directory or portal-only/token-gated Provider Directory pages. These
rows have no `api_base`, carry `metadata_json.provider_directory_blocked=true`,
and are skipped by resource import. They let the audit distinguish known
non-importable coverage blockers from unresolved endpoint-discovery gaps.

## Tables

- `provider_directory_api_endpoint`
- `provider_directory_endpoint_dataset`
- `provider_directory_dataset_resource`
- `provider_directory_bulk_acquisition_checkpoint`
- `provider_directory_bulk_output_checkpoint`
- `provider_directory_source`
- `provider_directory_capability`
- `provider_directory_insurance_plan`
- `provider_directory_practitioner`
- `provider_directory_organization`
- `provider_directory_location`
- `provider_directory_practitioner_role`
- `provider_directory_healthcare_service`
- `provider_directory_organization_affiliation`
- `provider_directory_endpoint`

### Excellus BlueCross BlueShield and Univera Healthcare full A6 directories

Excellus BlueCross BlueShield (`pdfhir_16514e416a13c8b817e820bf`,
`https://fhir.excellusbcbs.com/fhir/api`) and Univera Healthcare
(`pdfhir_be3434632b17deec2c439f44`, `https://fhir.univerahealthcare.com/fhir/api`)
are configured for full six-collection (`A6`) anonymous Plan-Net acquisition
(`Organization`, `OrganizationAffiliation`, `Practitioner`, `PractitionerRole`,
`Location`, and `InsurancePlan`) with Profile participation enabled. On both
hosts, `HealthcareService` returns zero records and `Endpoint` is not
advertised. `InsurancePlan` records are brand-scoped per host: Univera exposes
Univera Healthcare (`Organization/10-40-0002`) plans while Excellus exposes
Excellus (`Organization/10-40-0001`) plans.

Because the HAPI FHIR server rejects unfiltered searches with HTTP 400 (and
Univera name-based `Organization` searches return HTTP 500), qualification
probes `Organization?_id=10-40-0002` on Univera and acquisition runs six
checkpointed phases in dependency order with internal parallelism
(`HLTHPRT_EXCELLUS_CONCURRENCY` / `HLTHPRT_UNIVERA_CONCURRENCY`, default 24,
cap 48) over gzip transport:

1. `Organization` fetches payer records (`10-40-0001`, `10-40-0002`, requiring
   `10-40-0001` on Excellus and `10-40-0002` on Univera) by direct GET and
   scans `10-50-0000` through `10-50-9999` in 20-ID batches (with direct-GET
   fallback on count or duplicate anomalies) to capture all live Excellus,
   Univera Healthcare, and partner networks.
2. `OrganizationAffiliation` queries each discovered network using server-issued
   `_searchmeta`/`_page` continuations to collect distinct affiliation IDs and
   hydrates every affiliation canonically via `_id` batches (with direct-GET
   fallback), preserving all network and location references.
3. `Practitioner` scans `family=A..Z` in parallel contiguous chunks using
   server-issued `_searchmeta`/`_page` continuations and follows any tail links.
4. `PractitionerRole` streams acquired `Practitioner` IDs and reads matching
   roles in 100-ID `_id` batches (with direct-GET confirmation of any missing
   IDs).
5. `Location` collects all distinct `Location` references from acquired
   `PractitionerRole` and `OrganizationAffiliation` rows and reads them in
   100-ID `_id` batches.
6. `InsurancePlan` scans `name=A..Z,0..9` in parallel contiguous chunks using
   server-issued `_searchmeta`/`_page` continuations.
7. Post-scan reference closure resolves remaining referenced provider/facility
   `Organization` nodes (`10-70-*` in 25-ID batches matching the upstream page
   cap, `10-40-*` by direct GET) and records server-confirmed HTTP 404
   references as `confirmed_not_found` while failing closed on transport errors.

### Legacy institutional network snapshot helpers

The earlier two-resource (`Organization`, `OrganizationAffiliation`) scoped
snapshot helpers (`provider_directory_network_traversal`,
`provider_directory_network_first_intake`, and
`provider_directory_network_snapshot_scope`) remain retained for historical
editions and regression coverage while active Excellus imports use the full A6
compact-v2 path.

### Retained artifact byte access

`HLTHPRT_PROVIDER_DIRECTORY_ARTIFACT_ROOT` is mandatory for retained artifact
reads. It must name a persistent absolute directory outside filesystem roots and
system temporary trees. The root and every existing ancestor must be real
directories, not symlinks. Deployment creates the root explicitly; a read never
creates a missing blob directory.

Every retained producer and reader shares one canonical relative layout:
`blobs/<sha256[0:2]>/<sha256[2:4]>/<sha256>`. Code must obtain those components
from `retained_artifact_blob_components`; producers must not invent another
layout. Producers create and durably install content explicitly before registry
admission. Consumers receive neither the configured root nor a path, locator, or
file descriptor.

The public reader claims the sealed campaign once, binds the exact consumer
claim generation, and uses descriptor-relative `openat` traversal with
`O_DIRECTORY` and `O_NOFOLLOW`. It retains directory descriptors while bytes are
streamed and revalidates the path, inode, mode, size, active claim, campaign
digest, consumer reference, artifact, layout, and selected range before
completion. Full and layout-range reads hash exactly the bytes they stream; they
do not add whole-artifact pre-read or post-read hashing passes. Successful
context exit requires at least one completed verified read and releases the
exact claim generation. Consumer exceptions remain primary while cleanup is
best effort.

### Endpoint dataset publication

#### Fixed-size dataset admission receipts (M1)

Finalized datasets that carry a generic or canonical content proof now also
write a nullable version-1 admission receipt. The receipt stores the proof
kind and validated proof digest, a sorted bounded resource-family summary, and
a digest of proof-excluded top-level publication metadata. Artifact selection
uses those fixed-size fields and never opens the raw shard arrays for a sealed
row. Unsealed legacy rows retain a fail-closed compatibility path only while
their metadata is at most 1 MiB and their generic proof has at most 1,024
shards; larger unsealed rows are not selectable.

This is the expand/backfill phase only. The columns remain nullable and this
release does not add a required-seal or `NOT NULL` cutover. Backfill exactly one
finalized generic dataset per repeatable-read transaction:

```bash
python main.py start provider-directory-admission-backfill \
  --dataset-id synthetic-dataset-id
```

The command checks the raw JSON byte length before export (hard limit 256 MiB),
spools PostgreSQL binary COPY bytes and descriptor frames to private temporary
files, fully revalidates every descriptor and aggregate, recomputes the shard
set and canonical proof digests, then performs one locked `ctid`/`xmin` CAS.
An already sealed row is an idempotent success. Partial receipts, changed rows,
oversized metadata, invalid proofs, and unsupported proof kinds fail closed.
Retries require the same exact dataset id; a failed transaction leaves the row
unsealed. Legacy canonical proofs are admitted only when their complete proof
and publication contract fit the bounded 1 MiB capture and pass the existing
canonical, source-summary, outcome, and lineage validators.

The application proof validator is the admission authority for new terminal
writes. Database triggers enforce receipt shape, digest consistency, bounded
fields, and stale-update rejection, but do not claim cryptographic protection
against a hostile table owner. Direct same-owner writes are outside this
contract. Rollback keeps the raw publication metadata authoritative: stop the
backfill/read cutover first, deploy the previous application, then downgrade
the nullable-column migration. A later M2 may require receipts only after every
eligible legacy row has been independently revalidated.

`provider_directory_source` remains the plan/source alias catalog, but each
row with an importable API base also points to a deterministic
`provider_directory_api_endpoint`. The endpoint identity is the same identity
used to group resource acquisition: canonical API base, non-secret credential
descriptor, the complete resource-endpoint signature, and any connector-specific
transport contract. For ALOHR that connector contract includes the GraphQL URL,
tenant header and value, stream roots, and query hashes without storing a
credential. Endpoint rows are upserted before their source aliases. A new
source alias takes the acquisition endpoint immediately, while an existing
source alias retains its published serving endpoint until a replacement
dataset is promoted. This keeps plan names out of transport identity without
making an in-progress or failed acquisition hide the last published dataset.

When an acquisition contract changes, the next normal acquisition creates and
validates a fresh dataset under the new endpoint identity; it cannot reuse or
mutate a published dataset from the prior endpoint identity. Validated
replacement discovery uses immutable dataset `source_ids` metadata while the
stable source alias still resolves the old published evidence. Artifact
publication locks both endpoint identities and atomically publishes the new
dataset, installs its serving relations, and switches the source alias. Any
failure rolls back the entire cutover.

That endpoint grouping is an acquisition contract, not an implicit publication
scope. An artifact-only run with explicit `source_ids` publishes exactly those
source aliases, while still resolving and fencing the shared immutable endpoint
dataset. It does not expand the request to sibling rows that happen to carry the
same `endpoint_id`. An unfiltered artifact publication still selects all source
aliases sealed into each selected dataset's stored content proof. Datasets
without a stored proof retain the endpoint-wide legacy fallback, and existing
catalog rows outside the refreshed proof scope are copied forward.

For ordinary FHIR datasets, validation writes
`artifact-selection-receipt.v1`: the self-hashed source summary and exact
outcome counts are derived from the fully validated content proof in the same
repeatable-read transaction. Resolver selection and its lock fence treat that
bounded receipt plus the stored proof contract and SHA as authoritative. The
proof shard array remains audit and replay evidence and is intentionally not
reopened on every resolver read; any receipt or bound scalar drift fails the
fence.

A reviewed legacy current row can receive only that compact selection receipt
without relaxing or replacing the admission-seal validator. Validation is the
default and is read-only:

```bash
python main.py start provider-directory-selection-receipt-backfill \
  --dataset-id synthetic-dataset-id
```

Add `--apply` only after the validation result is accepted. The command
requires an unsealed current published row, validates the bounded FHIR source
summary, exact outcome, proof identity, parent scalars, and complete retained
resource-count keyset in one repeatable-read transaction, then stores only the
receipt with a locked identity CAS. Existing admission fields, raw proof bytes,
and resources are never changed. A retry of the exact stored receipt is an
idempotent success; conflicting receipts, any admission state, count drift, or
row drift fail closed.

Each endpoint acquisition writes to a non-current
`provider_directory_endpoint_dataset` candidate. Normalized resources are
stored once per `(dataset_id, resource_type, resource_id)` in
`provider_directory_dataset_resource`; the existing source-specific resource
tables and `provider_directory_source_resource` edges are still written for
compatibility. One deterministic compatibility alias owns those physical rows:
the lexicographically smallest `source_id` in the endpoint/resource import
group. Typed rows, source-resource edges, seen rows, linked-resource rows, and
stale cleanup are restricted to that owner. Catalog, probe, endpoint identity,
and import-diagnostic metadata still update every logical alias. Counts report
remote rows once rather than multiplying them by the alias count. Existing
historical alias copies are intentionally not deleted by this change; their
cleanup is a separate migration.

Historical twin-root statuses, policy-two documents, baselines, mismatches,
and proof metadata remain readable for audit and replay of already-finalized
records. They are not rewritten or aliased. A pending legacy twin status or any
policy-two source is rejected before a new endpoint candidate can initialize.

New sources omit legacy twin status or use
`pending_reviewed_subset_acquisition` with `required_root_count=1`. One
successful exhaustive acquisition becomes the validated candidate. Failed work
is retained as immutable evidence; after terminal disposition, recovery starts
a fresh campaign with a new cutoff and root. It does not adopt failed-root
checkpoints or create a comparison root. A new generation uses a new campaign
ID while old immutable proof remains historical evidence. Only an unactivated
policy-two generation may be replaced in place by an explicit new policy-one
campaign; activated and published generations stay immutable.

Candidate promotion requires the complete non-Profile serving bundle. Profile
publication remains a separate global operation governed by its selection and
capacity attestation, while corroboration remains optional. Promoting the
non-Profile bundle atomically installs its serving relations and changes the
current dataset/source pointers; it does not claim that the Profile serving
generation has been applied.

The validated dataset remains nonpromotable until its reviewed registry state
is deployed and discovery has synced every alias. Artifact ranking accepts a
reviewed candidate only when its campaign, scope, and hash/count proof are
exact. Unknown statuses, missing or mixed campaign IDs, and cross-generation
retries fail closed. Any pagination strategy, resource profile, page-count cap,
acquisition-enabled or coverage mode, partition configuration, alias scope,
resource endpoint, credential descriptor, or other acquisition-contract change
on the same endpoint requires an intentional campaign-ID bump. Artifact
eligibility also requires each attached reviewed
source's configured acquisition endpoint to remain the proven endpoint; its
serving `endpoint_id` may still point at the incumbent until atomic cutover.
Proof from a changed canonical base cannot be promoted.

### Current Dataset Rehydration

Use retained-dataset rehydration when the current published dataset is intact
but its source-scoped typed rows, canonical rows, or source-resource edges need
restoration before downstream artifact/profile publication. This mode makes no
HTTP requests and does not publish artifacts itself.

The request must name exactly one source, its current published dataset, and
the acquisition root. Before writes, it verifies source-to-endpoint identity,
current/published state, source provenance in publication metadata, the
declared resource count, and the ordered retained-payload digest. It repeats
the digest after processing. Bounded COPY prepares isolated typed, canonical,
and source-edge replacements while the immutable Source reader stays pinned.
Exact row parity and native receipts precede one atomic output/checkpoint cut.
Interrupted preparation retains resumable custody. A completed replay requires
the same admitted operation except for the control run ID, exact output
membership, and fresh native catalog receipts; it performs no Source writes.

The checkpoint migration adopts a relation created by runtime schema sync only
after validating its columns, primary key, foreign keys, and supporting indexes.

```bash
python main.py start provider-directory-fhir \
  --run-id "$REHYDRATE_RUN_ID" \
  --source-id "$PROVIDER_DIRECTORY_SOURCE_ID" \
  --dataset-rehydrate-only \
  --rehydrate-dataset-id "$CURRENT_DATASET_ID" \
  --rehydrate-acquisition-root-run-id "$ACQUISITION_ROOT_RUN_ID" \
  --rehydrate-batch-size 5000
```

For a carrier-scale retained dataset, preserve the emitted
`PROVIDER_DIRECTORY_DATASET_REHYDRATE_DONE` JSON as benchmark evidence. It
includes the before/after digest and per-resource input, mapped, rejected,
typed, canonical-hash, and source-edge counts. Do not publish artifacts until
every selected resource has `state=complete`, `rejected=0`, `typed_extra=0`,
`canonical_extra=0`, and `source_edge_extra=0`.

Checkpointed acquisitions retain the candidate `dataset_id`. Candidate identity
uses `provider_directory_pagination_root_run_id` when an external orchestrator supplies
it, so pagination and partition/reverse-lookup retries across multiple hops
continue the same non-current dataset. Partition checkpoints are scoped to that
root lineage and a stable search-strategy version; changing strategy cannot
reuse cursors from the prior strategy. An unrelated fresh run cannot skip
completed partitions into a new empty candidate. Aetna Commercial and UHC are
included in checkpoint-capable source policy. An incomplete UHC partition scan
emits the same required-resume signal as an incomplete paginated scan, even
though its partition state lives in
`provider_directory_reverse_lookup_checkpoint`.

Ordinary checkpointed sources may opt into the existing stable census verifier
with `provider_directory_opaque_cursor_census: true`. Completion requires equal
unfiltered counts before and after acquisition, processed rows, and distinct
candidate resources. Partial terminal pages, duplicate identities, count drift,
or a completed checkpoint without its proof fail closed. A deferred terminal
count resumes from the committed terminal receipt after checking its exact
request, counters and native candidate count. It does not replay the terminal
page. The opt-in changes the checkpoint contract; it cannot certify older
ordinary checkpoints. Explicit census REST requests retain shared server
cooldowns as durable retry boundaries, including requests queued without a
resource deadline.

Partition configurations may select `census_mode: "unfiltered-leaf-sum-v1"`
when an exact unfiltered count is available but a broad ranged count is not.
This mode retains planned splits separately from failed count requests and
requires every final leaf count to remain unchanged after both existing
resource passes. The leaf sums, unfiltered pre/post counts and raw proof counts
must agree; native candidate validation still applies. Direct ranged-root
counts remain unobserved in this mode. Retry boundaries, changed checkpoint
contracts and unsplittable windows still fail closed. These observations do not
establish an atomic snapshot of a changing upstream directory.

The named-producer successor can move a stalled Highmark companion collection
to verified date windows of at most 4,000 resources. It keeps the original
cursor and staged observations bound to the same candidate. Completion
requires the existing census and both window passes to account for the
retained observations as well as the newly fetched content.

REST pagination checkpoints are keyed by canonical API base, resource type,
source scope, and acquisition root. A direct retry may adopt only its immediate
predecessor's row within the same root and candidate; a guarded fresh root gets
an independent row while failed-root evidence remains available for audit.
Unbounded deferred REST scans with a bound checkpoint and retained resets
disabled can retry transient fetch failures independently while sibling scans
continue. Each attempt resumes its existing cursor and releases its resource
slot while it waits for the next attempt. Page-fetch retries inside an attempt
follow the source's existing policy, including full server Retry-After
boundaries, and keep the slot until that attempt settles. Retry boundaries
follow each source's existing policy; the configured resource deadline spans
attempts. Consecutive failures without durable page/row advancement use the
existing fetch-attempt budget. With no resource deadline, that budget also
limits total attempts, even when progress advances. Without a resource
deadline, waits over 600 seconds between attempts defer to the existing
continuation path while retaining the boundary returned by the source's
existing retry policy. Anthem and explicit census policies retain full server
boundaries; the ordinary REST policy keeps its existing 600-second Retry-After
cap. Exhaustion remains explicitly incomplete and retains partial data.
The existing progress channel reports sanitized per-resource `resource_scans`
state, error class, attempt and `retry_not_before`; live fences also populate
the ordinary durable retry metrics. Specialized census and bulk paths retain
their existing policies.
For a current-version census, a direct retry resets an expired continuation or
terminally drifted resource slice once, re-establishes its pre-count proof, and
re-fetches that slice from its canonical start URL. It never treats the failed
slice as complete or alters the other completed resource slices. A replacement
execution after that reset must use
`--no-restart-expired-current-census-slice` to preserve the active slice if its
new cursor also expires.
Failed-root checkpoint retention is intentionally conservative: cleanup must
first prove that the endpoint candidate is neither current nor
active/incomplete and that no orchestrated run in the root lineage is live.
Deployments that manage this database with `manage sync-structure` apply the
same root-key change through an idempotent, advisory-locked reconciler. It
accepts only the known legacy or current primary-key shape and fails closed on
unresolved lineage. Do not run `alembic upgrade head` merely to apply this
change when the deployment's `mrf.alembic_version` intentionally trails its
sync-managed schema.

When an operator resumes a failed acquisition through the authenticated operator API,
the campaign harness can attach that existing lineage tip with
`--adopt-run ENTRY=RUN_ID --apply`. Adoption is GET-only: it requires an exact
manifest parameter match, validates the acquisition root, rejects a run that
already has a child, and refuses to proceed while an unrelated Provider
Directory run is active. This keeps the generated campaign report current
without hand-editing state or launching a duplicate full import.

Bulk acquisition checkpoints use the same endpoint candidate and acquisition
root. Their identity additionally binds the canonical API base, resource type,
source scope, Bulk strategy version, endpoint id, candidate `dataset_id`, and
export start request. The acquisition row stores encrypted status and manifest
capabilities, their immutable hashes, a URL-free manifest audit projection,
mutable owner/retry lineage, a lease, row count, lifecycle timestamps, state,
and error. Output rows store an encrypted URL capability and immutable hash plus
attempt, row-count, completion, timestamp, and error state for every selected
manifest output. Encryption derives a domain-separated Fernet key from
`HLTHPRT_PROVIDER_DIRECTORY_CHECKPOINT_KEY`. Decryption also supports the
comma-separated or JSON-array
`HLTHPRT_PROVIDER_DIRECTORY_CHECKPOINT_PREVIOUS_KEYS` key ring, allowing a
dedicated key to rotate while an accepted export is active.
`HLTHPRT_PROVIDER_DIRECTORY_CHECKPOINT_PREVIOUS_FERNET_KEYS` optionally accepts a
strict JSON array of previously derived Fernet keys: canonical URL-safe base64
strings encoding exactly 32 bytes. This avoids distributing previous master
credentials just to read retained checkpoints. The importer uses this ring only
for decryption; new ciphertext always uses the current primary key. A Fernet key
is symmetric and still grants cryptographic encryption and decryption capability,
so protect this ring as a secret. Its entries are already domain-derived keys;
they are not raw master credentials and are not derived again. Invalid nonempty
configuration fails closed without logging key contents. An empty array disables
the ring. The existing raw previous-key ring and control-token fallback remain
supported. No stored checkpoint rewrite is required for rotation.
Missing/wrong key configuration fails closed but remains retryable and does not
erase encrypted capabilities. Terminal completion or data-level failure clears
capability ciphertext while retaining hashes and audit data. A retry can adopt
an expired/retryable checkpoint only from its direct prior owner through the
same root and candidate identity; a fresh run receives a different checkpoint
and cannot adopt the old snapshot.

While consuming bulk bytes, the worker checks cancellation, deadlines and its
held checkpoint lock without reopening Source custody transactions for each
chunk. Full ownership and custody checks remain at bounded writes, including a
recheck after COPY before payload and byte-offset progress commit atomically.
Cancellation, deadline expiry or loss of ownership or the lock rolls back that batch.

Signed output links can expire before a large export is parsed. For the source ids
listed in `HLTHPRT_PROVIDER_DIRECTORY_BULK_SPOOL_SOURCES`, with byte-range resume
enabled and `HLTHPRT_PROVIDER_DIRECTORY_BULK_SPOOL_ROOT` set to a persistent
directory, the worker first saves every incomplete output of an export as zstd
under `<root>/<checkpoint_id>/`. All incomplete outputs download at once, up to 32,
whatever the source's output concurrency; throttling still halves that budget, and
parsing keeps the output concurrency. Downloads check the stored length and
strong-ETag validators. Each copy is written in fsynced frames,
so a broken download resumes from its last whole frame. Parsing starts once every
output is saved, reads the copies through the same response checks and byte
offsets, and deletes each copy when its output completes. While copies download,
each saved frame renews the checkpoint lease and rechecks ownership. An output
that already has a copy skips the link probe, so once every incomplete output is
saved, parsing and a retry after the links expire read only the copies. Without
both settings, outputs stream directly as before.

When such a source is also listed in `HLTHPRT_PROVIDER_DIRECTORY_MERGED_ROLE_SOURCES`,
uses a semantic resource hash contract and has no PractitionerRole reverse lookup,
its PractitionerRole outputs take a grouped load instead of the stream. Worker
processes parse each saved copy and write every prepared role into local group
files under `<root>/<checkpoint_id>/group/`, chosen by a hash of its merged-role id.
Once an output's group files are durable, a `.done` marker is written and its copy
is deleted, so disk is freed output by output; the marker counts as holding the
bytes, so neither the link probe nor the download runs for that output again. The
worker then reduces one partition at a time, appends each merged role once through
the ordinary append and proof path, and writes a `.loaded` marker after the commit.
Last, all role outputs are completed together with the number of rows staged, and
the local files are deleted. Until then no output counts as complete, and a restart
continues from the markers: a partition without its marker is replayed, which only
stages a repeat. The worker count follows the container's CPU limit (one CPU stays
with the main process) unless `HLTHPRT_PROVIDER_DIRECTORY_BULK_GROUP_WORKERS` sets
it. An acquisition that already staged role rows through the stream is refused with
the terminal error `bulk_export_group_mode_changed` rather than mixing both ways in
one edition, and so is an acquisition whose grouping began when the setting is
turned off; a later run starts a fresh export. Linked-reference sampling
(`linked_resource_limit`) is not applied to grouped role exports. The copy root must
be on storage that outlives the worker pod: after grouping, the role data exists
only there until finish, because the copies are already deleted. For the same
reason the copy root setting must keep its value until the acquisition finishes:
the marker that refuses a mixed acquisition is kept there too, so a removed or
changed root loses both the role data and that refusal.

Workers prepare each role line on its own. When the compiled `ptg2_address_canon`
module provides `prepare_provider_directory_row_lines_v1`, they do it in native code
and write the same group line the Python path would; a line the native code cannot
reproduce exactly (for example a float value or a host name it does not normalize)
is prepared by the Python path alone, and the `.done` marker and the `grouped_load`
log line report those lines by reason (`python_lines`, `python_reasons`). A module
whose contract version differs fails the worker. Without the module, every line is
prepared by the Python path, one at a time, and reported under the reason
`native_unavailable`, so the staged rows are the same either way. Per-line
preparation applies no in-batch identity rule. One native role id that arrives twice
with different content is refused by the completion check that keeps one content
per native role, with the `provider_directory_resource_payload_conflict` error,
instead of while grouping. One id that arrives with no `meta` and again with only
`meta.lastUpdated` has equal content but two merged-role ids, and stays two merged
roles; the stream keeps one of them only when both share a batch.

The candidate is published only when every selected resource reports a
complete, unbounded, error-free scan with no next page remaining. Publication
locks the endpoint identity and atomically marks the prior current dataset
superseded before making the candidate current. Bounded, failed, interrupted,
or still-resumable candidates remain non-current, leaving the prior current
dataset unchanged. The publication hash and row count are computed in
`(resource_type, resource_id)` order with an incremental SHA-256 over bounded
database batches, so promotion does not materialize a multi-million-row
dataset in worker memory.

Endpoint dataset selection first applies
`metadata_json.provider_directory_supported_resources`, then intersects an
explicit `provider_directory_fully_enumerable_resources` list when present.
An explicit empty list therefore allows typed/source/canonical evidence writes
without creating or promoting a full/current endpoint dataset. This is the
guard used for Aetna Medicaid's targeted coverage mode.

## Typed Directory Evidence API Contract

The NPI detail response can expose the normalized Provider Directory evidence
that supports an address. Request `include_sources=true&include_evidence=true`
to opt into the full evidence shape. It adds typed `practitioner_roles` and
`insurance_plans` entries beneath the address's `provider_directory_sources`
entry. `include_sources=true` by itself is the compact provenance mode: it
returns source and catalog-alias context but does not resolve role, network, or
plan evidence. Clients that need the typed fields must request
`include_evidence=true` as well; compact responses are intentionally cheaper
and are not a partial representation of the full evidence contract.

Provider candidate search keeps directory provenance compact even when
`include_evidence=true`: it returns the matched source aliases plus raw address
and phone evidence identifiers, but does not expand the role/network/plan graph
for every candidate. Fetch the selected provider detail with
`include_sources=true&include_evidence=true` when that typed graph is required.

Each returned `PractitionerRole` preserves the normalized operational fields
when supplied by the directory: `available_time`, `not_available`,
`availability_exceptions`, `new_patient_acceptance`, and `telehealth`, along
with reviewed `accepting_medicaid` evidence when a source explicitly supplies
that boolean, plus all normalized role identifiers, active status,
organization/service/endpoint references, specialty and code codings, telecom,
and period. Identifier evidence retains use, type codings and text, system,
value, validity period, and assigner reference/display when supplied. Each returned
`InsurancePlan` preserves its product-level identifiers in
`product_identifiers`, plan backbone structures in `plan_backbones`, and
`coverage`, in addition to the existing plan identity, status, names, type,
owner/administrator references, and period. A plan can be useful even when it
has no identifier, so consumers must not discard a typed plan solely because
`identifier` is null.

The immutable dataset also retains normalized identifiers on
`HealthcareService` and `OrganizationAffiliation`. Healthcare services retain
their source `comment` separately from `extra_details`; both fields can become
source-backed doctor-profile service evidence. The profile's
`years_of_practice` fact is an estimate derived from the earliest plausible
qualification start date. Its value always travels with the derivation basis,
basis start date, and as-of date; it is not a claim about the provider's age or
an independently verified employment start date.

Doctor profiles expose typed `OrganizationAffiliation` evidence as additive
`facts.affiliation` items. A `PractitionerRole` can reach an affiliation only
when the normalized `PractitionerRole.organization` resource id equals the
affiliation's normalized `participatingOrganization` resource id in the same
current immutable endpoint dataset and source lineage. The affiliation's
primary `organization` is descriptive context only and is never a provider
join key. An affiliation that supplies only that primary organization emits no
provider affiliation or network evidence.

Each affiliation value can retain normalized primary and participating
organization context, identifiers, network, healthcare-service and location
references, specialty and affiliation codings, telecom, active status, and
period when supplied. The compact profile remains schema version 1 because the
new fact category is additive; normalized source evidence carries the concrete
`OrganizationAffiliation` resource id, connecting `PractitionerRole` resource
id, endpoint, and immutable dataset id. Semantically identical values are one
profile item with bounded per-source evidence rather than duplicate public
facts. Profile reads remain a single indexed lookup against the precomputed
artifact and do not traverse the FHIR graph at request time.

### Profile publication batching and recovery

The `source-fact-role32-org32-member32-dataset-graph8-auth-npi5m-v6`
build strategy is an
executable resource bound, not only a label. Evidence publication uses 22
fact branches per source. The high-fanout `affiliation` branch is split into
32 deterministic PractitionerRole-resource buckets; `plan_membership` uses 32
OrganizationAffiliation-resource buckets; and `organization` executes both
resource-keyed branches under the matching bucket coordinate. This produces
115 bounded evidence statements per source. The executable-plan fingerprint
binds the exact per-fact resource-key scheme, so a v3 checkpoint or a
same-cardinality plan using a different bucket key cannot resume under v6.
Compact profile publication covers the full 10-digit NPI space in 400
half-open ranges of 5,000,000 values. A partial refresh with retained sources
outside the selected source set prepends one copy batch to each phase. A
global refresh where selected and retained sources are identical omits both
physical copy batches.

Before artifact payload insertion, the build creates source-plus-hash
expression indexes on the empty unlogged PractitionerRole and
OrganizationAffiliation scope tables. The indexes never target serving tables
and share the scope tables' bounded lifecycle. Creating them empty lets the
preventive scope projection include their complete write layout and avoids an
unforecast bulk index build before the first bucketed statement.

The durable Profile checkpoint records the exact next and total batch for both
phases. Its resume lineage includes a fingerprint of the ordered executable
plan: source/dataset pairs, retained sources, copy decisions, evidence
fact/bucket descriptors, and NPI ranges. A retry resumes only when the strategy,
plan fingerprint, immutable input lineage, stage-relation identity, and both
batch totals still match. A checkpoint from an incompatible execution shape is
dropped with its failed stages and rebuilt; it is never relabeled as progress
under the current geometry. Per-batch start, completion, row count, elapsed
time, and phase totals are emitted to worker logs. At the initial or resumed
checkpoint boundary and after each committed batch, the same worker also
projects that durable offset through the existing control-run
`progress`/`heartbeat_at` contract. The dashboard therefore exposes
`provider-directory profile evidence batches` with the exact
`115 * selected-source-count` total (plus an optional copy batch), followed by
`provider-directory profile compact NPI batches` with 400 ranges (plus an
optional copy batch). Progress uses `unit=batches`, carries the immutable
profile build/generation identity and current source/fact/bucket or NPI-range
descriptor, and restarts from the checkpoint's committed offset without
regressing within a phase. Resource-keyed batches expose authenticated
`resource_bucket`, `resource_bucket_count`, and `bucket_schemes` details;
legacy `role_bucket` fields remain for dashboard compatibility but must not be
read as a PractitionerRole key for `plan_membership` or the composite
`organization` branch. The exact stage percentage remains in
`progress.detail.stage_pct`,
while the top-level percentage is mapped monotonically into the enclosing
publishing interval from step 4/7 through step 5/7. Consequently the first
inner batch replaces the outer 4/7 snapshot immediately instead of being
discarded as a lower percentage, and the final outer 5/7 update cannot regress
behind a completed inner phase. This mapping is a deterministic completed-work
fraction, not an elapsed-time prediction or ETA. Status writes occur only at
batch boundaries,
never per evidence row or NPI. The enclosing `provider-directory publishing
artifacts` phase resumes after Profile publication completes.

### Profile capacity admission

An attested global Profile build has no implicit capacity defaults. Deployments
must provide both
`HLTHPRT_PROVIDER_DIRECTORY_PROFILE_CAPACITY_LIMITS_JSON` and
`HLTHPRT_PROVIDER_DIRECTORY_PROFILE_CAPACITY_TRUST_JSON`. The limits document
uses contract `healthporta.provider-directory-profile-capacity-limits.v2` and
closes the artifact batch size, database-pool reserve, `work_mem`,
`maintenance_work_mem`, per-backend temp limit, build and statement deadlines,
lock timeout, minimum free-space floor, row ceilings, and byte ceilings for
all six relation classes: `artifact_scope`, `evidence_stage`,
`affected_npi_stage`, `profile_stage`, `evidence_target`, and
`profile_target`. Each relation cap includes scratch bytes, target growth,
deleted logical bytes, temp bytes, and WAL bytes as applicable.

The mandatory public trust document uses contract
`provider-directory-database-capacity-trust-v2`. It pins the stable
environment and attestor, observed database and tablespace/volume identity,
and a bounded, key-id-sorted Ed25519 verification-key set. Exactly one key is
active. A retired public key is retained only for a bounded verification
window: an already-assigned lease must have been issued no later than the
recorded retirement, and its expiry and build deadline must fit inside that
window. Unknown fields, duplicate JSON fields, signing/private material,
unknown keys, and post-retirement leases fail closed. Healthcare receives no
capacity signing key.

The worker derives the exact source-delta execution geometry, typed
artifact-scope row/byte projection, ordered batch-plan fingerprint, PostgreSQL
storage identity, worker/pool geometry, and required data/temp/WAL reservation.
Before signing, control-plane holds the exact queued follow-up and issues its
closed quiescence receipt. The authenticated healthcare endpoint
`POST /control/provider-directory/profile-capacity-preflight` accepts the
closed limits document and the exact v6/source-delta execution with an empty
capacity attestation. It serializes Profile state, proves that no competing
run, checkpoint claim, unexpired capacity consumption, or other open receipt
exists, and persists one immutable, replay-fenced preflight receipt. Replaying
the byte-identical unconsumed request returns the byte-identical receipt;
reusing its nonce with different input, replaying it after expiry or
consumption, or observing database/serving-state drift fails closed.

Before authority provisioning, the authenticated endpoint
`POST /control/provider-directory/profile-capacity-authority-projection`
accepts the smaller closed
`healthporta.provider-directory-profile-capacity-authority-projection-request.v1`
request containing only that execution and limits document. It computes the
same execution identity, geometry, storage-class reservation, artifact-scope,
runtime, and serving facts in a `SERIALIZABLE READ ONLY` transaction and
returns the self-hashed
`healthporta.provider-directory-profile-capacity-authority-projection.v1`
response. It never creates, replays, or consumes a capacity receipt and does
not accept a signing guard, lease, signature, trust document, or private key.

This projection route requires the ordinary control bearer token and a direct
loopback peer socket. It reads `request.conn_info.peername`, accepts IPv4 or
IPv6 loopback, ignores forwarding headers, and fails closed when the peer is
missing or malformed. Operators must call it through direct in-pod loopback
transport; the route must not be exposed through a Service, ingress, sidecar,
or other loopback reverse proxy. Its response is a review input, not capacity
authorization, and becomes stale when the selected Profile, database,
runtime, serving generation, or reviewed limits change.

First-generation Profile execution requires
`provider-directory-database-capacity-lease-v3`. Its Ed25519-signed body
contains `signing_preflight_guard` and
`signing_preflight_guard_sha256`. The closed guard carries the full canonical
control-plane and healthcare replay requests, both expected full receipts and
their hashes, the exact limits and external-storage-observation digests, the
held-follow-up preimage hash, fixed validation paths, and the replay fence.
The lease nonce is the healthcare receipt hash, and its expiry and database
geometry are exact-bound to the same chain. Lease v2 is recognized only as a
legacy contract and is rejected for this admission path.

The trust artifact's byte digest is checked by the authenticated
control-plane/GitOps bundle validator before installation; guard v1 does not
carry that digest. Healthcare instead performs the stronger local semantic
boundary at admission: it verifies the v3 signature against its independently
configured closed trust-v2 document and its exact authority, key, database,
tablespace, and volume pins, then records the selected public-key fingerprint
and key identity in the immutable consumption row. Thus a valid bundle digest
cannot substitute for healthcare trust verification, and a locally changed or
unauthorized trust assignment fails closed.

The worker selects the public verification key by the assigned envelope's
exact `lease.key_id`, verifies the v3 signature and complete guard, rechecks
the durable receipt and live runtime/storage/serving identities, and atomically
consumes the receipt and lease before creating scratch payloads. Receipt replay
for deployment validation is non-consuming; only actual admission performs
the single-use transition. A missing variable, malformed document, stale
signature, identity mismatch, insufficient reservation, expired deadline, or
changed projection fails closed; it cannot fall back to the legacy full
rebuild.

When a successful legacy Profile exists but the serving-generation singleton
does not, preflight validates a read-only virtual adoption candidate and signs
that exact state as `resolution=legacy_adoption`. No row is inserted before
lease verification. Admission recomputes and inserts the candidate only inside
the same serialized transaction that consumes the receipt and lease; any
failure rolls the insert back. The worst-case admission control-WAL projection
reserves three bounded metadata mutations for the receipt transition, lease
consumption, and possible serving-generation adoption.

All scratch tables and their required indexes are created empty before payload
DML. The worker projects aggregate physical growth and WAL across the complete
artifact scope before starting either admitted worker, then repeats physical,
row, and WAL checks after every frozen worker wave. Logged Profile stages use
the same pre-created-index rule, so the build never performs an unforecast
bulk index build after writing a large UHC payload.

## Provider Profile API Verification Matrix

`scripts/research/provider_directory_api_evidence_harness.py` is the
credential-safe consumer-API verification harness for every reviewed profile
source. Its source-of-truth is
`specs/provider_directory_profile_sources.json`, which selects the 17
acquisition, bulk-acquisition, or externally supported profile sources and
defines the resource profile applicable to each source. It is deliberately not
a replacement for an importer completeness run.

Each current source must prove all five matrix checks with a bounded current
overlay sample:

| Check | Consumer surface | Required proof |
| --- | --- | --- |
| `A` | provider detail with `address_key` | The exact current address-key request returns the source-backed address. |
| `P` | provider match candidates by phone | The normalized phone lookup returns the sampled NPI with exact FHIR source provenance. |
| `G` | provider match candidates by coordinates | A bounded `lat`/`long` radius lookup returns the sampled NPI with exact FHIR source provenance. |
| `F` | provider detail profile evidence | At least one source-backed profile fact exposes an allowed FHIR resource type and resource id. |
| `V` | provider detail profile/profile-evidence sources | The API source tuple exactly matches the current `source_id`, `endpoint_id`, `dataset_id`, credential-free API base, organization, and plan values. |

The harness obtains the expected `endpoint_id`, `dataset_id`, canonical API
base, organization, and plan from one current published endpoint dataset per
source. It does not trust a historical row or infer membership from catalog
aliases. Profile-fact evidence additionally requires a source-backed FHIR
`resource_type` and `resource_id`; role, plan, and network resource ids remain
verified through the existing typed witness checks when those resources are
applicable.

Geo candidate provenance is corroborated by exact `(npi, address_key)` matches
against address-overlay rows from current published Provider Directory runs.
This preserves source attribution when the coordinates are served by a
canonical base row, such as an NPPES address, while a Provider Directory row
confirms the same provider and canonical address. Stale overlays and matches
that share only coordinates are not accepted as provenance. This candidate
corroboration applies only to rows returned by bounded geo search; verifier
witness proof uses the exact detail response for the selected `(npi,
address_key)` and matching coordinates, while geo search proves reachability
and latency.

Resource applicability is data-driven. The profile specification maps each
source to its FHIR resource profile, so a source that does not support
`OrganizationAffiliation` is reported as not applicable rather than treated as
missing. ALOHR is explicitly modeled as the private `alohr` tenant GraphQL
connector contract with `Practitioner`, `Organization`, `Location`, and
`PractitionerRole`; it does not publish or synthesize
`OrganizationAffiliation` resources.

Run the harness against an authenticated consumer API with a credential-free
base URL and either a bearer token or API key. `--data-only` remains useful for
database fencing checks, but cannot pass the API matrix. The JSON report masks
phone values, reports only presence of address keys and coordinates, and emits
only credential-free provenance fields. It never serializes request headers,
tokens, API keys, passwords, or response bodies.

Both resource shapes can include `fhir_provenance`. This is a bounded,
sanitized projection for debugging and traceability, not the source FHIR
resource: it may contain selected `meta` values, `self_url`, `fetch_url`, and
`fetch_mode`. URL values are reduced to an identity form without userinfo,
query parameters, fragments, matrix parameters, or named credential path
segments. Repeated metadata collections are capped at
32 values and exposed text is capped at 2,048 characters; malformed or empty
values are omitted. Treat this as diagnostic provenance, not as a URL to
replay or an authorization artifact.

ALOHR roles are retained even when the public GraphQL row has no address.
Missing telehealth or Medicaid-acceptance values remain unknown rather than
being converted to `false`. ALOHR organization rows do not synthesize a
self-referential `OrganizationAffiliation`; affiliations require explicit
relationship evidence from a source. Synthetic ALOHR resource identities use
non-replayable `urn:healthporta:provider-directory:alohr:...` values while the
GraphQL endpoint remains the separately sanitized fetch provenance.

Plan resolution is source-scoped and current-dataset scoped. For a requested
role or affiliation, the resolver first restricts `InsurancePlan` candidates
to the same source IDs, then uses only resources in that source's current,
published endpoint dataset. Direct plan references and Plan-Net/network-derived
plans therefore cannot pull a historical plan row or a plan belonging to a
different source alias into the evidence response.

The dormant rooted-graph acquisition path treats the published Practitioner
cohort as an immutable database root. Initialization creates every
PractitionerRole search with one `INSERT ... SELECT`; query JSON, SHA-256, and
query IDs are derived in SQL and checked against the same canonical contract as
the Python builders. It does not load the root ID census into application
memory, and it does not create the InsurancePlan census at initialization.

Each successful query terminalizes its retained witnesses and inserts the
deduplicated direct-read and OrganizationAffiliation frontier in the same
transaction. The database trigger requires the discovery parent to have become
terminal in that transaction, so a later registration pass cannot leave the
stored graph ahead of its work queue. Exact direct-read HTTP 404 and 410
responses use completed `missing_http_status` witnesses: they participate in
terminal and rooted-graph hashes and satisfy reference closure, while transport,
validation, and other real failures remain `error` rows that prevent sealing.

The full InsurancePlan census has a dedicated claim. Generic claims exclude it,
and the database admits it only after the exact Practitioner root set is
complete, every retained root reference has a completed direct-read witness,
and every retained root Organization has a completed affiliation search. That
transition freezes root work and returns the sorted, database-derived root
network anchors used for the local plan intersection. Plan-only closure can then
expand, and sealing repeats the fixed-point checks before recording comparison
roots. None of these dormant persistence contracts activate acquisition or
publication by themselves.

The packaged default-off register, acquire/admit, and publish phases are
documented in [Rooted Provider Directory graph operator](provider-directory-rooted-graph-operator.md).
They use separate lowercase-true gates and never dispatch the global Profile
build from a source-local publication receipt.

Inline evidence returns at most 100 plans per role. Exact `returned`, `total`,
and `truncated` metadata tells consumers when the complete plan set must be
queried through the catalog/search API instead of expanding it into every
provider-detail response.

Provider, plan, network, and location references are retained as raw FHIR
references first. Address canonical linkage can be filled later through
`provider_directory_location.address_key`. Network references are resolved to
FHIR `Organization` names during PTG corroboration so served PTG
`network_names` can be matched without denormalizing network names into
PTG price rows. Raw Provider Directory network names are context only; serving
should treat them as network proof only after emitting concrete
`provider_directory_network_matches` objects with both `ptg_network_name` and
`provider_directory_network_name`.

Artifact publishing also stages keyable `Organization.address` rows into
`address_archive_v2`, not only `Location` rows. This lets
`entity-address-unified --refresh-mode provider-directory-partial` carry
Provider Directory organization-address evidence into `address_sources` with a
real `address_key`, so API search can find those providers by address key and
phone once the scoped unified refresh has run.

## Pricing Address Corroboration

Provider Directory FHIR can upgrade unified addresses from NPPES-only inference
to payer-directory corroboration. The helper
`provider_directory_address_corroboration_sql()` builds the query shape for
`provider_directory_address_corroboration`, which matches:

- `entity_address_unified.npi` / `inferred_npi` to `provider_directory_practitioner.npi` or
  `provider_directory_organization.npi`;
- FHIR roles/affiliations to referenced FHIR locations, including locations
  reached indirectly through referenced `HealthcareService.location` resources;
  and
- FHIR `provider_directory_location.address_key` to unified
  `entity_address_unified.address_key`.

The importer can publish `provider_directory_address_corroboration` as an
unlogged table during artifact publishing when `publish_corroboration=true`,
`--publish-corroboration`, or `HLTHPRT_PROVIDER_DIRECTORY_PUBLISH_CORROBORATION=1`
is set. This pays the expensive FHIR/unified-address join once after a full
import, adds lookup indexes for serving and audit checks, and keeps API-side PTG
address overlay fast. The disposable smoke helper can still build the same
relation as a view for small fixture schemas, but normal dev and scheduled
imports leave this disabled unless a PTG corroboration refresh is explicitly
needed.

Standalone/manual corroboration publishes refresh
`provider_directory_network_catalog` before building the corroboration table.
The monthly artifact chain already publishes the catalog as its own step, then
builds corroboration from that fresh catalog without running the catalog publish
twice.

Rows in this relation are Provider Directory evidence, not direct TiC location
evidence. Address-only rows remain public
`address_verification.address_network_binding=inferred_from_provider_identity`
with `address_verification.address_evidence_level=provider_directory_address`,
because they prove the provider/address relationship but not the PTG
plan/network relationship. Serving promotes rows to
`address_verification.address_network_binding=payer_directory_corroborated_location`
with `address_verification.address_evidence_level=payer_directory_network_location`
only when either the FHIR `InsurancePlan` identifier matches the PTG plan or
the served PTG `network_names` strictly match a referenced FHIR network
`Organization` name/alias. A served network-name match must be exposed as
`provider_directory_network_name_matched=true` with
`address_verification_evidence.matched_on` ending in `_network_name` and
concrete network-name match details. The database view's
`provider_directory_network_matches` column stores raw referenced FHIR network
organizations (`name`, `aliases`, `resource_id`, `ref`). The public API
`address_verification.provider_directory_network_matches` field is stricter:
serving emits only reconstructed PTG-to-directory matches that contain both
`ptg_network_name` and `provider_directory_network_name`.

## Usage

Seed the source catalog without network probes:

```bash
python main.py start provider-directory-fhir --seed-db-path /tmp/provider_directory.db --seed-only --no-probe
```

Seed from the SQLite catalog plus a pinned retest snapshot:

```bash
python main.py start provider-directory-fhir \
  --seed-db-path /tmp/provider_directory.db \
  --retest-results-path /tmp/retest_results.json \
  --seed-only \
  --no-probe
```

Probe every seed source and import full open-access resource pages:

```bash
python main.py start provider-directory-fhir \
  --seed-db-path /tmp/provider_directory.db \
  --import-resources \
  --full-refresh \
  --resource-limit 0 \
  --page-limit 0 \
  --page-count 100 \
  --stream-batch-size 5000 \
  --bulk-export \
  --source-concurrency 4 \
  --publish-artifacts \
  --stale-cleanup \
  --concurrency 12 \
  --timeout 10
```

Use `--source-query` and `--limit` for small payer-specific smoke runs. Resource
fetches default to sources marked open/none in the seed plus sources whose
unauthenticated metadata probe returned a valid FHIR CapabilityStatement. This
keeps stale or overly conservative seed `auth_type` values from hiding a
directory that is actually readable. Pass `--include-credentialed` or
`--include-auth-required` only for controlled tests.
An explicit `source_ids` resource-import request fails with
`provider_directory_requested_sources_not_selected_for_resource_import` when
validation and policy select none of those sources. The diagnostic includes
the requested ids and non-zero selection skip counts. Broad catalog runs retain
their existing skip-and-continue behavior; there is no implicit allow-empty
exception for an explicitly requested source import.
`--full-refresh` makes omitted `resource_limit` and `page_limit` default to `0`,
where `0` means unbounded. The importer still has a hard pagination loop guard
from `HLTHPRT_PROVIDER_DIRECTORY_MAX_FULL_PAGES` (default `10000`) so a broken
endpoint cannot run forever. `stream_batch_size` flushes long resource scans to
Postgres in batches so a large payer endpoint does not need to retain every row
in worker memory before the first upsert. `source_concurrency` controls how
many source resource imports can run at once; keep it low for full refreshes so
slow public FHIR servers are not overloaded. When multiple seed rows point to
the same canonical FHIR base with the same credential mode, the importer fetches
that directory once and fans out persisted rows under each source id, preserving
catalog/source provenance without doubling upstream API traffic. When
role/affiliation rows reference resources outside the fetched page slice,
`linked_resource_limit` bounds optional direct FHIR reads for those referenced
Practitioners, Organizations, Locations, HealthcareServices, InsurancePlans, and
Endpoints. A value of `0` disables that linked fallback; full refresh normally
relies on the direct resource collections. `linked_resource_deadline_seconds`
optionally bounds the linked fallback per source so a slow remote endpoint does
not hold the whole import chain after the direct resource collections have been
captured.

During REST acquisition, each active source group's `resource_fetch_timing` map
contains a snapshot per resource type. Check `timing_available`, `fetch_mode` and
`timing_scope` before using numeric fields. Generic page-loop snapshots expose
current-attempt elapsed time, fetched pages/rows, written rows, HTTP duration,
write/checkpoint duration, prefetch and cooldown counters. Resumed offsets and
lineage totals are separate: work retained by a previous attempt must not inflate
the current attempt's throughput. Attempt work remains cumulative if an expired
cursor causes a traversal restart. These snapshots use the existing throttled
progress updates and add no per-page status writes.

For `paged_acquisition_loop`, `attempt_elapsed_seconds` starts after initial
resume/census setup and includes traversal and terminal completion, including
post-counts and proof/checkpoint work. `source_fetch_elapsed_ms` covers page HTTP
calls; it excludes census requests and retry backoff sleeps.
`checkpoint_persist_elapsed_seconds` measures in-loop page persistence, including
its page writes; it excludes deferred terminal census/checkpoint work.
`stream_write_elapsed_seconds` includes terminal writes and each write's progress
callback. Prefetch can overlap HTTP and persistence, so these durations must not
be added together. Bulk export, partitioned scans, GraphQL and official
file connectors explicitly report timing as unavailable where equivalent
measurements are not implemented; unavailable values do not mean zero cost.
Compare complete acquisition, validation and publication on identical data
before claiming an end-to-end speed improvement.

The REST page-prefetch pilot is default-off. It requires
`HLTHPRT_PROVIDER_DIRECTORY_REST_KEEPALIVE=true` and either
`HLTHPRT_PROVIDER_DIRECTORY_REST_PAGE_PREFETCH=true` or the boolean task parameter
`rest_page_prefetch=true`. An explicitly false or invalid global prefetch setting
disables it for every task. A task setting of `false` disables it for that task;
an absent or `null` task setting preserves the environment default. Request settings
are task-local and restored after completion, failure or cancellation. Persist
source-qualified settings with the request so retries retain their original profile.
It is fail-closed to the
pilot source allowlist and only a generic, single-start, checkpointed, unbounded
streaming scan that does not retain rows. Any declared or configured credential,
partitions, bounded scans, and specialized acquisition paths stay sequential
unless the reviewed v3 exception below is independently enabled. The pilot
starts at most one trusted continuation while the current page is written and
checkpointed; it does not consume that result until the current checkpoint
succeeds. A configured resource deadline bounds the speculative request to its
remaining time, and an expired result is discarded before parsing or
persistence. Resource diagnostics report prefetch eligibility,
started/consumed/discarded page counts, and residual wait time without exposing
cursor URLs or payloads.

Reviewed server-issued subset v3 scans remain excluded unless a second,
dedicated switch is also set:
`HLTHPRT_PROVIDER_DIRECTORY_REST_PAGE_PREFETCH_SERVER_ISSUED_SUBSET=true`.
This admits only a fresh, candidate-bound, exact-source lineage with no retry
parent, one anonymous pinned session, one reviewed start URL, unbounded
streaming, and no retained in-memory rows. It does not add a source-base
allowlist and does not enable current-version v2 scans. Use the same setting
for the campaign's single fresh root. The overlap changes only
request timing: the next
validated source-issued GET may run while the current page's rows, proof shard,
and checkpoint are committed, but it is never parsed or consumed before that
commit succeeds. Disable the subset switch or set the global prefetch switch to
`false` to restore sequential transport;
no proof, checkpoint, or campaign identity changes.

After the pilot is verified, set
`HLTHPRT_PROVIDER_DIRECTORY_REST_PAGE_PREFETCH_DETERMINISTIC=true` to extend the
same depth-one overlap to the compiled allowlist of stateless numeric
`_skip`/`_offset` sources. Their continuation coordinates are normalized with
`_sort=_id`; pages are still consumed, written, and checkpointed in order. This
flag does not enable parallel page shards and does not admit response-issued
opaque token families. It is independently default-off so the deterministic
expansion can be enabled or rolled back without changing the pilot.

To roll back only the deterministic expansion, unset
`HLTHPRT_PROVIDER_DIRECTORY_REST_PAGE_PREFETCH_DETERMINISTIC` or set it to
`false` and restart the worker; the pilot remains enabled. To disable both,
set `HLTHPRT_PROVIDER_DIRECTORY_REST_PAGE_PREFETCH=false`. Unsetting it restores
the request's setting, which may still enable the qualified pilot.
No schema or checkpoint-format change is involved, so the existing durable
checkpoint resumes on the sequential path.

Resource-cursor concurrency is opt-in. Set
`HLTHPRT_PROVIDER_DIRECTORY_RESOURCE_SCAN_CONCURRENCY=2` (or pass
`resource_scan_concurrency=2`). Accepted values are `1` through `8`; the default
request value remains `1`. Optional source metadata
`provider_directory_resource_scan_concurrency` may lower the requested cap.
Isolated Source storage retains its existing two-connection write pool while
resource downloads overlap; ordinary storage requires one spare database
connection. No new source
enrollment or catalog edit is required to use the existing request option.

The importer falls back to `1` unless the scan is anonymous, keepalive-backed,
unbounded, streaming, checkpointed and deferred-materialization acquisition
with one source worker and one start URL per resource. Linked-resource,
reverse-lookup, effective Bulk, stale-cleanup and reviewed census paths keep
existing serial behavior. A rejected source-level Bulk selection can still use
parallel REST acquisition. Dependency-ready collections start largest first,
using the previous published snapshot's resource counts as estimates. Unknown
sizes keep their existing relative order; the role collection remains a serial
tail. Counts influence scheduling only, never completion or validation.

Optional source metadata `provider_directory_resource_fetch_order` supplies a
unique list of directory resource names for the initial order and unknown-size
ties. Published counts still take precedence. This scheduling hint never adds
resources or changes completion requirements. Source metadata
`provider_directory_request_interval_seconds` paces all its cursor chains
together; eight chains do not authorize eight simultaneous sends past a
source's rate limit. The Alabama carrier directory uses a 1.1-second interval,
100-row pages, and source-issued `ct` links. Its anonymous directory access
does not use patient authorization credentials. Issued URL bytes are retained
by the common asynchronous transport. The reviewed endpoint uses the common
durable cursor checkpoints; scans without a bound checkpoint keep the existing
single-chain safety gate. The North Carolina public carrier directory uses a
0.1-second shared interval, gzipped 100-row pages across its five populated
Plan-Net collections (`M5`), durable checkpoints over server-issued
`_getpages`/`_pageId` continuations, and accepts populated `searchset` HTTP 206
gateway pages while rejecting empty HTTP 206 responses. The Michigan public
Blue Cross directory uses gzipped 100-row pages across its five populated
Plan-Net collections (`M5`), deterministic HL7 R4 ID and reference
normalization for relay-prefixed identifiers, durable offset- and
network-partitioned checkpoints with explicit `_include` harvesting, false-empty
HTTP 200 verification retries, and post-scan reference closure. The Louisiana
public Blue Cross directory (`Louisiana Blue`) uses a 0.1-second shared
interval, 1000-row pages across its six populated Plan-Net collections (`A6`),
gateway-accepted browser `User-Agent` headers, durable checkpoints over
server-issued `ct` continuations, and the primary-organization affiliation
fallback in typed FHIR cell projection where `OrganizationAffiliation` omits
`participatingOrganization`. The Massachusetts public Blue Cross directory uses
gzipped 50-row pages across its five populated Plan-Net collections (`M5`),
durable checkpoints over server-issued `cursorMark` continuations
allowlist-rewritten from `myfindadoctor.bluecrossma.com` onto the canonical
`openapi.bluecrossma.com` base, primary-organization affiliation fallback,
latest-observation replay reduction, and short per-route proxy deferral on
gateway HTTP 424 bursts. The Kansas City public Blue Cross directory
(`blue-kc`, Blue Cross and Blue Shield of Kansas City) uses gzipped 50-row pages
across its five populated Plan-Net collections (`M5`), normalization of its
`YYYYMMDD-01-01` period starts to FHIR dates (an unreadable start excludes the
record from network membership), durable checkpoints over validated same-origin
`cursorMark` continuations (where `_summary=count` and `_total=accurate` return
HTTP 400 and `_count=1` reports `Bundle.total`), primary-organization
affiliation fallback, and latest-observation replay reduction while retaining
distinct parallel `plannet-Network` `Organization` IDs that share a display
name. The Blue Cross of Idaho public Smile CDR directory (`bcbs-idaho`, rooted
at `/` without a `/r4` prefix) uses gzipped 1000-row pages across its seven
populated Plan-Net collections (`A7`; `Endpoint` returns HTTP 401 and is
excluded), durable checkpoints over server-issued root-path `_getpages`
continuations, and promotes Plan-Net `network-reference` extensions on
`OrganizationAffiliation` onto `OrganizationAffiliation.network` during parsing.
The four public CareFirst BlueCross BlueShield
CMS Interop 1.0 directories (`carefirst-mapd`, `carefirst-egwp`,
`carefirst-dsnp`, and `carefirst-chpmd`) use a 0.25-second shared interval,
gzipped 250-row pages across their five Plan-Net collections (`M5`), browser
`User-Agent` headers, and durable checkpoints over validated root-relative `ct`
continuations; `Organization` is probed directly because `/metadata` returns
HTTP 404. On `carefirst-mapd` and `carefirst-egwp`, `Organization` completes in
wave 1 before `PractitionerRole` and `OrganizationAffiliation` run so
per-provider `plannet-Network` rows can be indexed from candidate storage and
normalized into canonical network references; on `carefirst-dsnp` and
`carefirst-chpmd`, checksum-validated 10-digit `PRN` identifiers are projected
to standard US NPI identifiers and each `PractitionerRole` receives the
canonical LOB network reference, with canonical `plannet-Network` organizations
persisted at reference closure. The Hawaii Medical Service Association (`hmsa`)
public Plan-Net FHIR R4 directory on port 9443 enforces a 1,000-result
`SearchTooCostly` search cap with 100-row `page`/`queryId` continuations across
its `R8` collections; its five populated collections (`Organization`, `Location`,
`Practitioner`, `HealthcareService`, and `PractitionerRole`) use the shared
versioned capped `_lastUpdated` partition strategy (ceiling 800, 1-second
minimum width, twin content passes, and pre/post census verification),
checksum-validated `HMSA-<NPI>` Organization IDs are projected to standard US
NPI identifiers, flat `newpatients` extensions are normalized, missing
`plannet-Network` Organizations referenced by `PractitionerRole` are closed
after completed scans, and org-only `PractitionerRole` entries (carrying
`organization` and `network` references without `practitioner`) are projected
into canonical `plannet-OrganizationAffiliation` records during reference
closure whenever upstream `/OrganizationAffiliation` does not already cover
those participating-organization network memberships. The public Medica Plan-Net FHIR R4 directory
(`medica`, `MEDICAHEALTHPLANS_I`/`MEDICAHEALTHPLANS` covering Medica, Dean
Health Plan, and Prevea360) uses anonymous public `Subject-Token` headers,
gzipped 100-row pages across its six populated collections (`A6`), validated
root-relative `/v1/fhir` continuation links rewritten onto the canonical gateway
base, deterministic normalization for non-FHIR insurer identifiers, swapped US
`Location.position` coordinates and `Address(...)` debug text suffixes, durable
type- and offset-partitioned checkpoints with explicit `_include` harvesting,
false-empty HTTP 200 verification retries, and post-scan direct-GET reference
closure. The CountyCare Health Plan (`countycare`) public 1upHealth Plan-Net
FHIR R4 directory at `/r4/publiccountycare` exposes all eight `R8` collections
(with `Organization`, `Location`, `Practitioner`, `PractitionerRole`, and
`OrganizationAffiliation` populated and `InsurancePlan`, `HealthcareService`,
and `Endpoint` returning empty search sets) using byte-preserved server-issued
`_after`/`_offset` cursors, 100-row page caps, same-collection continuations,
and durable checkpoints; `PractitionerRole` resources without native network
extensions receive the canonical CountyCare network reference, and missing
`plannet-Network` Organizations referenced by `PractitionerRole` and pharmacy
`OrganizationAffiliation` are closed after completed scans. The Cascade Health
Alliance (`cascade-health-alliance`) public 1upHealth Plan-Net FHIR R4
directory on the 1upHealth gateway exposes all eight `R8` collections (with
`Organization`, `Location`, `Practitioner`, and `PractitionerRole` populated)
using the same cursors, page caps, and checkpoints; its `PractitionerRole`
resources carry no network extension and receive the canonical Cascade Health
Alliance network reference, whose `plannet-Network` Organization is persisted
after completed scans. The GlobalHealth
(`globalhealth`) public 1upHealth Plan-Net FHIR R4 directory at
`/v1/global/r4/public` exposes all eight `R8` collections (`Endpoint` returns an
empty search set) and is configured without a source-specific module: four
collections scan in parallel over byte-preserved server-issued `_after` cursors
with 100-row page caps and durable checkpoints, and every `PractitionerRole` and
`OrganizationAffiliation` already references the single typed `plannet-Network`
Organization, so no network normalization is applied. The Upper Peninsula Health
Plan MI Coordinated Health (D-SNP) public 1upHealth Plan-Net FHIR R4 route
`uphp/r4/public-dsnp` (`uphp-dsnp`) on the 1upHealth gateway uses gzipped
byte-preserved server-issued `_after`/`_offset` cursors, 100-row page caps,
same-collection continuations, and durable checkpoints; every
`PractitionerRole` network reference is normalized to the route's single
`plannet-Network` Organization, which its `InsurancePlan` and
`OrganizationAffiliation` resources also reference.

The Network Health Wisconsin (`network-health-wi`) public 1upHealth Plan-Net
FHIR R4 directory uses gzipped 100-row pages across its `R8` collections with
byte-preserved server-issued `_after`/`_offset` cursors, same-collection
continuations, and durable checkpoints; four collections (`Organization`,
`Location`, `Practitioner`, and `PractitionerRole`) are populated, empty
`PractitionerRole` `network-reference` stubs are normalized to the canonical
Network Health Wisconsin network reference, `Location` uses its first alias as a
fallback name when `name` is absent, and the canonical `plannet-Network`
Organization is persisted at reference closure.

The Premera Blue Cross (`premera`, WA and Premera BCBS Alaska) public Opala
Plan-Net FHIR R4 directory declares all eight Plan-Net collections (`R8`) with
anonymous access, pages capped at 50 rows, and server-issued root opaque `q`
query continuation links. Its five populated collections (`Organization`,
`Location`, `Practitioner`, `HealthcareService`, and `PractitionerRole`) use
pre- and post-scan `_summary=count&_total=accurate` census verification, bounded
parallel offset windows (with lossless adaptive `address-postalcode` prefix
partitioning for `Location` and automatic unfiltered fallback), durable
checkpoints, same-origin relative reference normalization, and post-scan
direct-GET reference closure, while `InsurancePlan`, `OrganizationAffiliation`,
and `Endpoint` are scanned as standard empty collections.

The Neighborhood Health Plan of Rhode Island (`nhpri`) public Plan-Net FHIR R4
directory uses 500-row pages across its eight declared collections (`R8`),
same-collection byte-preserved `ct` continuations with durable checkpoints,
shared 0.05-second pacing with 4-way collection scan concurrency, and pre/post
`_summary=count` opaque-cursor census reconciliation across its four populated
collections (`Organization`, `Location`, `Practitioner`, and `PractitionerRole`)
and four empty collections (`InsurancePlan`, `HealthcareService`,
`OrganizationAffiliation`, and `Endpoint`). Swapped `Practitioner.qualification`
NUCC taxonomy codings that place the 10-character NUCC code in `display` and an
internal integer in `code` are normalized before parsing so downstream
projection extracts the standard taxonomy code.

The American Health Advantage (`american-health-advantage`) public Plan-Net
FHIR R4 directory uses the six populated collections in `A6`. The importer
preserves same-collection `ct` links, checkpoints 500-row pages and reconciles
`_summary=count` before and after each scan. `HealthcareService` and `Endpoint`
returned empty search sets during qualification. Medical plans, practitioner
roles and organization affiliations identify networks through native Plan-Net
references. A pharmacy plan without a network reference stays unlinked even
when its identifiers match those of a medical plan.

The Patrius Health (`patrius-health`) public Plan-Net FHIR R4 directory uses
500-row pages across its eight declared collections (`R8`), same-collection
byte-preserved `ct` continuations with durable checkpoints, shared 0.05-second
pacing with 4-way collection scan concurrency, and pre/post `_summary=count`
opaque-cursor census reconciliation across its seven populated collections
(`InsurancePlan`, `PractitionerRole`, `Practitioner`, `Organization`,
`Location`, `HealthcareService`, and `OrganizationAffiliation`) and empty
`Endpoint` collection. `PractitionerRole`, `OrganizationAffiliation`, and
`InsurancePlan` carry native Plan-Net network references to a typed
`plannet-Network` Organization, so no source-specific normalization is applied.

The public Essence Healthcare (`essence-healthcare`) HealthLX directory uses the
six Plan-Net collections in profile `A6`. The shared importer requests up to
250 rows per page, checkpoints the server's `_getpages` links at the `LMRS`
base and reconciles each collection with its pre- and post-scan counts.
`InsurancePlan.network`, the `PractitionerRole` network-reference extension and
`OrganizationAffiliation.network` point to network Organizations. Affiliations
use the primary `organization` when `participatingOrganization` is absent.
The catalog lists only Organizations declared as networks by this directory.
Other Organization references remain in the source records. Use each plan's
`period` to determine which year its network references cover.

The Providence Health Plan (`providence-health-plan`) public PH TECH HAPI FHIR
R4 directory uses gzipped 1000-row pages across its eight declared collections
(`R8`), server-issued root-path `_getpages` continuations with durable
checkpoints, shared 0.05-second pacing, and 4-way collection scan concurrency
across its seven populated collections (`InsurancePlan`, `PractitionerRole`,
`Practitioner`, `Organization`, `Location`, `OrganizationAffiliation`, and
`Endpoint`) and empty `HealthcareService` collection. `PractitionerRole`,
`OrganizationAffiliation`, and `InsurancePlan` carry native Plan-Net network
references to typed `plannet-Network` Organizations, and
`OrganizationAffiliation` populates `organization` without
`participatingOrganization` so typed FHIR graph projection applies the
primary-organization affiliation fallback.

The HealthPartners (`healthpartners`, distinct from Health Partners Plans)
Provider Directory FHIR R4 endpoint requires approved OAuth2 client-credentials
tokens (`system/*.rs`). To minimize upstream requests across all plans and
networks while using every allowed call immediately, acquisition crawls
`InsurancePlan`, `OrganizationAffiliation`, and `PractitionerRole` sequentially
with gzipped 1000-row `_include=*` pages at 0.05-second spacing until HTTP 429,
resuming via `Retry-After` or 60-second probe cooldowns across hourly resets
with durable `ct` continuation checkpoints and batched `_id` reference closure
for referenced `Practitioner`, `Organization`, and `Location` nodes (`A6`)
without per-ID fallback on confirmed-absent references.

The public Blue Shield of California and Promise Health Plan Plan-Net FHIR R4
directory (`blue-shield-ca`) covers all eight populated collections (`R8`) using
gzipped 100-row pages over stateless `_getpages`/`_pageId` JWE continuation
links whose mandatory trailing slash before `?` is preserved, indexed-predicate
partitions (`status` on `Endpoint` and `InsurancePlan`,
`type`/`partof`/`endpoint` on `Organization`, `endpoint=Endpoint/BSCA-ENDPOINT`
on `Location`, `HealthcareService`, `OrganizationAffiliation`, and
`PractitionerRole`, and `gender` on `Practitioner`) to avoid unfiltered upstream
timeouts, durable JWE cursor checkpoints, Western-hemisphere US `Location`
longitude sign repair, checksum-validated BSCA `?NPI` identifier promotion, and
50-ID batched reference closure with confirmed HTTP 404 handling.

The Priority Health
(`priority-health`) public Plan-Net FHIR R4 directory on 1upHealth exposes all
eight `R8` collections anonymously using byte-preserved server-issued
`_after`/`_offset` cursors, 100-row pages, same-collection continuation
validation, and durable checkpoints across its five populated collections
(`Organization`, `OrganizationAffiliation`, `Location`, `Practitioner`, and
`PractitionerRole`, with empty `InsurancePlan`, `HealthcareService`, and
`Endpoint` search sets); `PractitionerRole` `newpatients.fromNetwork` references
are promoted into standard Plan-Net `network-reference` extensions,
`Organization` completes in wave 1 so `plannet-Network` identifier codes resolve
identifier-only `OrganizationAffiliation.network` references, and typed FHIR
cell projection enables the verified primary-organization fallback when
`OrganizationAffiliation` omits `participatingOrganization`.

CareSource (`caresource`) also names the networks of a `PractitionerRole` only in
`newpatients.fromNetwork`. Each of these networks counts as membership, whether
or not the role accepts new patients.

The Empower Healthcare Solutions (`empower`) public 1upHealth Plan-Net FHIR R4
directory scans only `Organization`, `Practitioner`, and `PractitionerRole`.
Its `PractitionerRole` resources reference a practitioner and a practice-site
`Organization` but no `Location` or network; each `Organization` carries one
`work` address, and the upstream `Location` collection holds unreferenced
weekly copies of those site addresses. Each role therefore receives the
canonical Empower network reference and a reference to a `Location` derived
from its `Organization` work address (same resource id, inactive when the
`Organization` is inactive), and the derived `Location` rows and the canonical
`plannet-Network` Organization are persisted after completed scans.

The public Medical Mutual of Ohio Plan-Net FHIR R4 directory
(`medmutual`, case-sensitive `/provider/R4` base) uses 200-row pages, a
0.05-second shared interval, bounded three-collection concurrency, and durable
checkpoints over validated server-issued HAPI `_getpages` continuations
rewritten onto the canonical public base across its `R8` collections (seven
populated collections plus empty `Endpoint`); `InsurancePlan` is probed
directly because `/provider/metadata` is hosted outside `/provider/R4`,
expired resumed cursors rejected by the gateway restart cleanly from page one,
leaked internal `fullUrl` hosts are canonicalized, `plannet-Network`
`Organization` resources receive the Plan-Net `ntwk` type coding, Edifecs
boolean new-patients extensions on `PractitionerRole` and `HealthcareService`
normalize to Plan-Net `newpatients` codes, and placeholder `InsurancePlan`
display entries are stripped.

The public Blue Cross and Blue Shield of Nebraska (`bcbs-nebraska`)
Plan-Net FHIR R4 directory at `/r4/public` advertises all eight Plan-Net
collections (`R8`; six populated plus empty `InsurancePlan` and `Endpoint`)
using gzipped 100-row pages, byte-preserved server-issued `_after`/`_offset`
cursors, same-collection continuation guards, and durable checkpoints;
checksum-validated 10-digit NPI identifiers without an explicit system are
promoted to standard US NPI identifiers, BCBSNE `netwk`/`ins` Organization
types are mapped to canonical Plan-Net `ntwk`/`payer` codings with
`plannet-Network` profile tags, and BCBS BPD `networkreference` and
`newpatients` extensions are normalized to standard Plan-Net extensions during
parsing.

The public Paramount Health Care Plan-Net FHIR R4 directory (`paramount`) on
Aidbox exposes seven anonymous collections (`A7`: `InsurancePlan`,
`Organization`, `HealthcareService`, `Practitioner`, `OrganizationAffiliation`,
`Location`, and `PractitionerRole`; `Endpoint` returns HTTP 401 and is
excluded). Root-relative `/fhir` continuation links are resolved strictly onto
the canonical base; large collections run sequentially with checkpointed
bidirectional `_id`-sorted page windows (`_total=none`, midpoint overlap
bridging, bounded deep-page concurrency, and `active`-split slices for
`PractitionerRole`), and a collection whose server counts or newest
`meta.lastUpdated` change during the scan is failed closed and its staged rows
discarded so the next attempt plans it again; `OrganizationAffiliation` and
`PractitionerRole` wait for a complete `Organization` scan; `InsurancePlan` records with uniform
`medi` coding are normalized from official plan names; dual-tagged
`ntwk`/`prvgrp` provider groups are separated from payer networks with canonical
`plannet-Network` organizations persisted at reference closure; and NUCC
`qualification` extensions on `PractitionerRole` are promoted to specialty
codes.

The following public 1upHealth Plan-Net FHIR R4 directories are also registered
without source-specific modules. Each uses the same anonymous byte-preserved
server-issued `_after`/`_offset` cursors, 100-row page caps, same-collection
continuations, durable checkpoints and parallel collection scans, and their
`PractitionerRole` resources carry native network references to typed
`plannet-Network` Organizations, so no network normalization is applied:
The Health Plan Medicare (`the-health-plan`, `A6`; the plan's separate public
Medicaid `publicMHT` and WV CHIP `publicCHIP` directories are not included),
Fallon Health (`fallon-health`, `R8`), Johns Hopkins Advantage MD
(`johns-hopkins-advantage-md`, `R8`), Johns Hopkins Priority Partners
(`johns-hopkins-priority-partners`, `R8`), AIDS Healthcare Foundation (`ahf`,
`A6`), Viva Health (`viva-health`, `A6`), South Country Health Alliance
(`south-country`, `A6`), Advanced Health (`advanced-health`, `A6`), Hamaspik
Choice (`hamaspik`, `A6`), VNS Health (`vns-health`, `R8`), MMM Healthcare
Medicare Advantage (`mmm-medicare-advantage`, `R8`), MMM Multihealth Medicaid
(`mmm-multihealth-medicaid`, `R8`), Health First Health Plans
(`health-first-fl`, `A6`), Zing Health (`zing-health`, `R8`), MCS Classicare
(`mcs`, `A7`) and HealthTeam Advantage (`healthteam-advantage`, `A6`). `A6`
and `A7` entries skip collections that returned empty search sets. On VNS
Health, network references on pharmacy `OrganizationAffiliation` and on
`InsurancePlan` rows that the server reports as deleted are kept as unresolved
references. MMM addresses in Puerto Rico use the `PR` state code and ZIP+4
postal codes, which the existing address normalization accepts. The AllCare
Health (`allcare`) public Plan-Net FHIR R4 directory exposes seven `A7`
collections (`Endpoint` search requires an `organization` parameter and is not
enumerated) using absolute server-issued `_offset` next links, 1,000-row pages,
and durable checkpoints. The upstream repeats some `PractitionerRole` and
`HealthcareService` ids on adjacent rows with differing list fields; each
repeat is merged into one resource by list-field union, within a page and
across a page edge by reading the single neighboring row, and any repeat that
differs outside list fields still fails the payload conflict check.

Capital Health Plan (Florida) publishes three product routes on the public
1upHealth gateway
(`capital-health-plan-commercial`, `capital-health-plan-medicare` and
`capital-health-plan-individual` at `/v1/chp/r4/public-comm`, `public-ma` and
`public-qhp`), each scanned as its own `R8` source with gzip, byte-preserved
server-issued `_after` cursors, 100-row page caps, same-collection
continuations, durable checkpoints and six-way collection concurrency. A
`PractitionerRole` without a `network-reference` extension receives its
product's in-network reference (the shared commercial network on the commercial
route, the published Medicare and commercial networks on the other two), and
network Organizations referenced but absent from the `Organization` collection
are read by id after completed scans, with a clean `404` persisted as a
`plannet-Network` Organization and any other failure failing closed.

The Blue Cross & Blue Shield of Rhode Island (`bcbs-rhode-island`)
public Plan-Net FHIR R4 directory uses a 0.1-second shared interval, 1000-row
pages, and durable checkpoints over validated `_count`-stepped `_skip`
continuations across its six populated collections (`A6`: `InsurancePlan`,
`Location`, `Organization`, `OrganizationAffiliation`, `Practitioner`, and
`PractitionerRole`), with EOF verification across filtered
`OrganizationAffiliation` windows, Plan-Net normalization of inverted
payer/provider `OrganizationAffiliation` references, and post-scan direct-GET
reference closure for `plannet-Network` `Organization` resources, coverage-area
`Location` resources, and any remaining missing referenced `Organization`,
`Location`, or `Practitioner` records (`HealthcareService` and `Endpoint` are
excluded).

The public UPMC Health Plan Bulk FHIR R4 directory (`upmc`) exposes its provider
directory exclusively through unauthenticated `Group/ProviderDirectory/$export`
NDJSON files hosted on `content.upmchp.com` across its `A7` profile
(`Organization`, `OrganizationAffiliation`, `Practitioner`, `PractitionerRole`,
`Location`, `HealthcareService`, and optional `InsurancePlan`); synchronous REST
resource searches return HTTP `401`/`404` and `/metadata` returns
`CapabilityStatement` JSON with `Content-Type: application/xml`. Each
downloadable NDJSON (~3.10 GB total uncompressed across the six populated files)
streams in bounded 64 KiB chunks with strong-`ETag` `Range`/`If-Match`
checkpoints and exact byte-length verification, while the listed
`InsurancePlan.ndjson` completes cleanly as an optional empty collection on
confirmed HTTP `404`. All six downloadable NDJSON blobs currently carry
`Last-Modified: Wed, 15 Jan 2025` even though `$exportStatus` emits current
`transactionTime` timestamps; both values are preserved in collection
diagnostics. Swapped US `Location.position` coordinates, `Organization/--1`
payer references on `OrganizationAffiliation`, and `Network/<id>`
`network-reference` extensions on `PractitionerRole` are normalized before
persistence, and missing `plannet-Network` Organizations referenced by
`PractitionerRole` or `OrganizationAffiliation` are closed after completed
scans.

The public SummaCare Plan-Net FHIR R4 directory (`summacare`) uses strict
`Accept: application/fhir+json` gzipped fetches across its seven `A7`
collections (`Organization`, `Location`, `OrganizationAffiliation`,
`HealthcareService`, `InsurancePlan`, `Practitioner`, and `PractitionerRole`);
`/metadata` and `/Endpoint` return HTTP 401 Bearer, so `Endpoint` is excluded
and qualification probes `Organization` directly. Because advertised `next`
links and entry `fullUrl` values leak an internal NXDOMAIN host whose
`_getpages` continuations return HTTP 401 when rewritten, acquisition ignores
server `next` links, advances synthetic `_sort=_id&_count=200&_offset=<M>` row
offsets with duplicate-page guards and durable checkpoints, rewrites leaked
internal resource URLs onto the canonical public base, trims padded
`Organization.alias` strings, and closes missing `Organization` and `Location`
references after completed scans. Individual clinician collections
(`Practitioner` and `PractitionerRole`) currently return empty HTTP 200 search
sets upstream while populated institutional, network, plan, service, and
location collections are captured in full.

The public UCare (Minnesota) Plan-Net FHIR R4 directory (`ucare`,
`https://api.ucarefhir.com/r4/public`, hosted on 1upHealth; `/r4` requires
authentication) configures all eight `R8` collections with anonymous unfiltered
scans over byte-preserved server-issued `_after`/`_offset` cursors capped at
100 rows per page, same-collection continuation enforcement, and durable
pagination checkpoints. Five collections are populated (`Organization`,
`PractitionerRole`, `Practitioner`, `Location`, and `OrganizationAffiliation`),
while `InsurancePlan`, `HealthcareService`, and `Endpoint` return empty HTTP
200 search sets. Display-only network references on `PractitionerRole`
(`network-reference`) and `OrganizationAffiliation` (`network`) are normalized
to deterministic canonical `Organization` references during parsing, and
post-scan reference closure reads missing target nodes by direct GET and
persists the canonical `plannet-Network` and payer `Organization` records.
UCare is in Minnesota rehabilitation transitioning Medicaid (`2026-10-01`) and
Individual (`2027`) plans to Medica while the public FHIR directory remains
live.

The unified public Sentara Health Plans / Optima Health / AvMed Plan-Net FHIR R4
directory (`sentara-avmed`) serves Sentara, Optima Health, Virginia Medicaid,
and AvMed across seven populated collections (`A7`) with durable checkpoints
over validated `_count`/`page` continuations (250-row pages for `Organization`,
`InsurancePlan`, `HealthcareService`, and `OrganizationAffiliation`, and
1000-row pages for `Location`, `Practitioner`, and `PractitionerRole`), shared
0.1-second pacing, and four-way bounded collection concurrency; `/metadata` and
`/Endpoint` return HTTP 404, so qualification probes `InsurancePlan` directly,
confirmed past-end HTTP 404 continuations terminate cleanly, valueless
identifier stubs are stripped, non-Luhn `us-npi` values are quarantined from NPI
projection, and missing `InsurancePlan` network and payer `Organization` records
are closed after completed scans. AvMed's documented base
`https://avmp.interop.avmed.com/avmp/api/plannet` serves the same backend
(identical ordered resource IDs on live `InsurancePlan`, `Practitioner`, and
`Location` pages, with links pointing to the canonical host), and the canonical
`InsurancePlan` collection carries the six AvMed Florida plans, so the alias is
not registered separately.

The McLaren Health Plan (`mclaren`) public 1upHealth Plan-Net FHIR R4 directory
for McLaren Medicare at `/r4/public-ma` is acquired as profile `M5` with the
same cursor, page-cap and checkpoint behavior. Its `PractitionerRole` resources
carry no network reference, so each receives the canonical McLaren Medicare
network reference and the canonical `plannet-Network` Organization is persisted
at reference closure. Collection searches omit most `Location` rows that roles
reference while instance reads still return them, so every referenced
`Practitioner`, `Organization` and `Location` missing from the completed scans
is read by id; a `403` or `429` response stops the closure instead of retrying.
Collection searches also return most `Practitioner` NPIs in `identifier.id`
instead of `identifier.value`; a ten-digit NPI found there is copied to `value`
before the resource is parsed.

The Alliant Health Plans (`alliant`) public 1upHealth Plan-Net FHIR R4
directory at `/r4/public` uses the same `R8` cursor contract with
`Organization`, `Location`, `Practitioner`, and `PractitionerRole` populated.
Its roles link practitioners and locations only through `display` strings
carrying upstream business identifiers, so `Practitioner` and `Location`
resources are keyed by their single NPI or Alliant location identifier,
matching `display` strings become references, NUCC taxonomy `code` extensions
become specialties, and every role receives the canonical Alliant network
reference whose `plannet-Network` Organization is persisted after completed
scans.

The CommunityCare of Oklahoma commercial (`communitycare-ok-commercial`),
Medicare Advantage (`communitycare-ok-medicare`), and marketplace
(`communitycare-ok-marketplace`) public 1upHealth Plan-Net FHIR R4 directories at
`/r4/public-prod-comm`, `/r4/public-prod-ma`, and `/r4/public-prod-qhp` scan the
six populated `A6` collections with the same cursor, page-cap, and checkpoint
contract and request gzipped pages; `HealthcareService` and `Endpoint` are empty
upstream and are not scanned. Roles and affiliations carry native network
references. After completed scans, referenced network Organizations the scan did
not return are read by id, and a network that returns `404` but is named by
`InsurancePlan.network` is synthesized from those plan names; any other missing
network fails the run.

The shared public `Subject-Token` Plan-Net FHIR R4 insurer connector serves
twenty-four additional insurer directories (`regence`, `asuris`, `bridgespan`,
`health-advantage`, `arkansas-bcbs-medicare`, `independent-health`, `cdphp`,
`quartz`, `hpn-shl`, `mercycare`, `amerihealth-caritas-oh`,
`amerihealth-caritas-next`, `amerihealth-caritas-nc`, `amerihealth-caritas-pa`,
`amerihealth-caritas-la`, `amerihealth-caritas-de`, `amerihealth-caritas-nh`,
`amerihealth-caritas-dc`, `keystone-first-chc`, `keystone-first-pa`,
`first-choice-next`, `select-health-sc`, `performcare-pa`, and `performcare-nj`)
with per-insurer anonymous `Subject-Token` caching and HTTP 401 refresh, gzipped
100-row pages across `A6` or `M5` profiles (`bridgespan` and `health-advantage`
use `M5` where `InsurancePlan` is empty; `performcare-nj` uses `A6` as a
facility-focused directory with empty `Practitioner` and `PractitionerRole`),
validated root-relative `/v1/fhir` continuation links rewritten onto each
insurer's canonical gateway base, deterministic normalization for non-FHIR
insurer and network identifiers, swapped US `Location.position` coordinates and
`Address(...)` debug text suffixes, `Organization?type=ntwk`/`type=payer`
seeding alongside unfiltered offset-window partitions with explicit `_include`
harvesting, false-empty HTTP 200 verification retries, and post-scan direct-GET
reference closure.

Request concurrency starts at the configured transport allowance. A throttling
or unavailable response (`429`, `503`, `504`), or a transport timeout, halves
that origin's allowance down to one, without resetting or restarting any
resource cursor. Valid `Retry-After` deadlines delay subsequent requests.
Already active requests finish before the lower allowance admits another send.
The reduced allowance lasts for the transport's lifetime. Source aliases on the
same origin share it; other origins retain their own allowance.

Each collection retains its own sequential server-issued cursor. For sources
already qualified for complete last-updated partitions, up to two independent
window downloads may overlap within the same request budget. One writer commits
window results and checkpoints; a second proof pass follows the first committed
pass. Completed windows survive retries, and failed or uncommitted downloads
can be fetched again. This cannot renew an expired opaque cursor or establish
coverage for a source that lacks a verified partition contract.

Retries, prefetch and windows share the endpoint request allowance, including
shared rate-limit cooldown. Independent source groups retain their separate
allowance within the run's bounded total. Existing worker admission controls
still govern concurrent imports. Progress records requested/effective resource
concurrency. Set the value back to `1` for subsequent workers to restore serial
acquisition; do not restart active imports just to change this setting.
Checkpoint identities and formats remain unchanged.

Set `allow_retained_pagination_reset=false` to preserve downloaded pages when a
continuation would require restarting its collection. The importer refuses that
restart and retains the existing checkpoint. The retry endpoint inherits the
setting and cannot enable resets for the same acquisition root. Direct create
requests reusing that parent or root must also explicitly keep the value false;
omission or true is refused. Fresh requests without this field keep their
previous behavior. This setting does not renew vendor cursors or establish
collection completeness.

If resource rows were imported before canonical resource storage was enabled,
populate the canonical resource and source-edge tables from existing
source-level rows without refetching payer FHIR endpoints:

```bash
python main.py start provider-directory-fhir --canonical-backfill-only
```

Use `--resources Location,Practitioner` to backfill only selected resource
types during controlled validation. Resource selection accepts the legacy
comma-separated string, a JSON array such as `["Location", "Practitioner"]`,
or an already-decoded list from the control API. Every selected entry must be a
string naming a supported resource; malformed arrays and non-string entries are
rejected clearly. This backfill is additive/idempotent: it
upserts canonical rows keyed by `(canonical_api_base, resource_type,
resource_id)` and source edges keyed by `(source_id, resource_type,
resource_id)`.

Large resource batches use PostgreSQL `COPY` into temporary staging tables
before merging into the Provider Directory tables. Disable that path with
`HLTHPRT_PROVIDER_DIRECTORY_COPY_UPSERT=0` only for debugging. Tune the minimum
batch size with `HLTHPRT_PROVIDER_DIRECTORY_COPY_UPSERT_MIN_ROWS` (default
`100`). If the active driver cannot use `copy_records_to_table`, the importer
logs a short fallback message and continues with the values-based upsert path.

`--bulk-export` enables a safe FHIR Bulk Data fast path for resource reads. For
each selected resource type, the importer first tries `[base]/$export?_type=...`
with `Prefer: respond-async`, polls the returned status URL, streams matching
NDJSON output files, and writes rows through the same parser/COPY upsert path as
normal resource pages. If the payer returns a normal unsupported status such as
400, 404, 405, or 501, or returns a synchronous non-Bulk FHIR payload, the
importer falls back to the existing paginated FHIR search. Export attempts that
are accepted but later fail are recorded in the per-source resource diagnostics
as `fetch_mode=bulk_export` errors.
The Aetna Commercial/Medicare base is a known variant of this path: its
`$export` operation is accepted with `_type=...` and `Prefer: respond-async`,
but rejects the optional `_outputFormat` query parameter. That exception is
handled by source metadata so normal Bulk Data servers keep the standards-shaped
request while Aetna gets the gateway-compatible request. Row-bounded Aetna
validation keeps the compatibility Bulk path. Unbounded Aetna Bulk is enabled
only when the acquisition-only checkpoint mode has a run id, root lineage,
endpoint id, non-current candidate `dataset_id`, streaming writes, no resource
or page limit, `stale_cleanup=false`, and `publish_artifacts=false`. Otherwise
the importer keeps the existing paged behavior. Import metrics retain the compatibility
`bulk_export` flag and add `bulk_export_mode.requested`, `.effective`, and
`.effective_resource_fetches`, so a globally requested fast path is not
mistaken for the mode actually used by a source.

Before the export request, the importer reserves the root/candidate checkpoint.
Once a Bulk request returns HTTP 202, the accepted status URL is persisted
before polling. If a worker disappears while acceptance is in flight and leaves
an unresolved reservation, a retry fails closed rather than issuing a second
export with an unknown first-job outcome. A retry with a stored status URL polls
that same job until a manifest is accepted, or it uses the stored manifest
directly. The canonical manifest includes
`transactionTime`, `request`, `requiresAccessToken`, and the complete sorted
output identity. A changed manifest, unsafe status/output URL, expired status
job, or expired output fails closed. The importer never starts a replacement
export inside the same candidate after acceptance, and the prior current
endpoint dataset remains untouched.

Checkpointed exports have a finite pending allowance measured from the
persisted `accepted_at`, so retry descendants share the original deadline. The
task field `bulk_export_max_pending_seconds` and environment variable
`HLTHPRT_PROVIDER_DIRECTORY_BULK_EXPORT_MAX_PENDING_SECONDS` configure the
allowance; the default is seven days to cover Aetna's observed long-running
exports. Every HTTP 202 stores `next_poll_at`. Both delta-seconds and HTTP-date
`Retry-After` values are preserved up to the pending deadline, and a retry waits
for that durable boundary before polling. At expiry the checkpoint fails with
`bulk_export_status_deadline_exceeded`, clears encrypted status/manifest/output
capabilities, and cannot submit a replacement export. An operator must start a
fresh acquisition root/candidate to request a new export.

Each checkpointed resource also holds a PostgreSQL session advisory lock for
the complete request/poll/stream lifecycle. A competing retry fails retryably
before checkpoint adoption while that worker is alive. Before every streamed
database batch and before output/checkpoint completion, the worker checks the
same guard connection and persisted owner. Losing either fails before the next
write, closing the lease-expiry window between a row batch and its progress
update.

Each completed NDJSON output is skipped on retry. If a worker stops while one
output is streaming, that output is requested again from byte/line zero and
rewritten through idempotent resource upserts; this is output-level restart,
not byte-level resume. Batch progress persists rows written during the attempt,
and the output is marked complete only after the final batch succeeds. Endpoint
dataset promotion remains blocked until every output for every selected
resource is complete and every resource diagnostic is unbounded and error-free.

Bulk start and status requests must be HTTPS and remain on the payer origin.
Payer credentials are resolved only for the payer request URL. Manifest outputs
must be absolute HTTPS URLs without userinfo or fragments; IP-literal hosts are
rejected before `aiohttp` can bypass DNS resolution. Same-base outputs can
receive payer credentials only when `requiresAccessToken=true`; each external
host must exactly match `provider_directory_bulk_export_output_hosts` source
metadata and is downloaded without auth. Aetna currently allows only the
observed `storage.googleapis.com` host. External output that claims it requires
the payer access token is rejected. A custom resolver rejects non-global DNS
answers on every connection, and redirects are not followed, preventing DNS
rebinding or moving credentials/snapshot identity to a URL not present in the
accepted manifest. Status and output capability paths/queries are never logged;
operational logs retain only the host and a short SHA-256 identity.

Bulk `transactionTime` values must be timezone-aware, no more than 15 minutes
in the future, and no older than 45 days by default. The bounds are configurable
with `HLTHPRT_PROVIDER_DIRECTORY_BULK_MANIFEST_FUTURE_SKEW_SECONDS` and
`HLTHPRT_PROVIDER_DIRECTORY_BULK_MANIFEST_MAX_AGE_SECONDS`. They are checked
when accepting the manifest and again before endpoint-dataset promotion, so an
old snapshot cannot replace a paged/pre-migration current dataset that lacks
Bulk lineage, and an excessive future timestamp cannot poison later freshness
comparisons.

Full-refresh stale cleanup also uses an append-only unlogged seen stage by
default (`HLTHPRT_PROVIDER_DIRECTORY_SEEN_STAGE=1`). During fetch, resource ids
are copied into the run stage without a primary-key/index maintenance cost. When
all source groups finish, the importer builds one lookup index, deletes stale
rows for completed source/resource scans, and drops the stage table. Set
`HLTHPRT_PROVIDER_DIRECTORY_SEEN_STAGE=0` to fall back to the persistent keyed
`provider_directory_import_seen` table for debugging.

Stale cleanup is conservative. The importer deletes rows missing from the
current run only for a source/resource pair whose pagination completed without
an HTTP error, row cap, page cap, hard full-page cap, or loop detection. Bounded
sample scans can upsert fresh rows but cannot delete rows for incomplete
resource scans.

Artifact publishing is meant for full default-resource refreshes. It stamps
`provider_directory_location.address_key`, publishes Provider Directory location
rows into the shared address archive, and can optionally republish the
table-backed PTG corroboration relation used by serving/search. The CLI defaults
`--publish-artifacts` on only when the selected resources equal the full
Provider Directory resource set. PTG corroboration publication defaults off
because it is a global join; use `--publish-corroboration` only when refreshing
that optional relation is part of the run.
For newly staged FHIR keys whose archive rows still lack coordinates, artifact
publication also applies an indexed exact-`address_key` fallback from
`openaddresses_geocode`. It accepts duplicate OpenAddresses observations only
when their coordinate spread is within the configured duplicate tolerance and
rejects coordinate pairs outside plausible US and territory bounds. Existing
archive coordinates are never replaced. The later overlay and temporary
unified-address rebuild consume the enriched archive rows before their atomic
serving-table cutovers.
Small payer or single-resource smoke runs should pass `--no-publish-artifacts`
or `publish_artifacts=false`; otherwise a bounded test can spend most of its
runtime rebuilding global address artifacts that are unrelated to the smoke.

Long-running imports report source-probe, resource-import, and artifact-publish
progress back to an external orchestrator when the running worker image includes progress
callbacks. Older active workers still show generic `process_data running`
progress until they complete.

The recommended external schedule runs the Provider Directory chain
monthly: full `provider-directory-fhir` resource import, latest-run
Provider Directory partial `entity-address-unified` refresh, then the optional
table-backed PTG corroboration publish once the unified-address dependency is
fresh. This is the production path for continuous reimports; ad hoc smoke runs
should avoid publishing global artifacts unless they intentionally refresh the
shared serving evidence.

The latest-run Provider Directory partial `entity-address-unified` refresh must
not patch the live API serving table in place. It materializes the affected FHIR
address groups, copies unaffected live `entity_address_unified` rows into a
replacement heap, appends the rebuilt affected rows, indexes that replacement,
and publishes through the same short table-rename swap used by full refreshes.
Live `DELETE FROM entity_address_unified ...` patch publishing is intentionally
disabled because those deletes can lock the serving table and block API reads.

## Credentialed API Access

Anthem's registered production Provider Directory uses the exact base
`https://totalview.healthos.elevancehealth.com/resources/unregistered/api/v1/fhir/cms_mandate/mcd`.
The additive `anthem-provider-directory` catalog entry supports InsurancePlan,
PractitionerRole, Practitioner, Organization, Location, HealthcareService and
OrganizationAffiliation. It does not rewrite historical Availity or affiliated
insurer entries. Acquisition requires explicit source-ID selection; broad
scheduled imports exclude this endpoint, including catalog aliases, before
probing or downloading resources. The endpoint path alone establishes neither
Medicaid-only
coverage nor coverage of every affiliated insurer, product or state; preserve
native plan, network and office participation evidence.

The shared scheduler excludes explicitly unsupported types from its parallel
wave. With deferred isolated acquisition, the seven supported Anthem types can
scan independently, each owning its cursor; existing transport, storage and
capacity checks may lower concurrency. Within each fetch attempt, an Anthem
HTTP 500 page can use at most two existing cooldown cycles after its quick
retries. Each cycle keeps the same
URL and honors `Retry-After` and the resource deadline. Exhausted scans retain
their checkpoints and remain incomplete and non-current.

Named isolated candidates for this source use compact payload blocks while
preserving the original resource columns, observation order, IDs, hashes and
references. Ordered HealthcareService references use UUID arrays only when every
reference has the exact supported form; other references retain their full text.
Missing, null and empty fields remain distinct.

Before acquisition resumes, an existing plain candidate converts through bounded
COPY segments under the existing source transaction. Each segment reconstructs
and compares its original rows before committing conversion progress. Interrupted
conversion resumes from that progress, with the old input heaps retained until
validated publication handoff. Handoff removes those exact superseded inputs and
their conversion metadata in one transaction; a failed handoff restores both.
Conversion does not change pagination checkpoints,
resource reset boundaries or allocation sequence gaps. It switches the candidate
to compact storage only after complete structural and row-count validation.

Publication moves the closed compact relations into the immutable edition and
uses the existing atomic pointer switch and rollback. Bounded readers reconstruct
the original resource shape; unknown formats and missing backing rows fail closed.
Storage reduction does not establish faster processing or a capacity guarantee;
measure acquisition, validation, publication and readers on the intended dataset.

Configure an exact `api_bases` or `sources` credential rule using the existing
secret-mounted JSON format below. Anthem uses OAuth2 `client_credentials` with
Basic client authentication at
`https://totalview.healthos.elevancehealth.com/client.oauth2/unregistered/api/v1/token`,
then Bearer authorization for directory reads. Developer-portal credentials are
not API credentials. The client ID and secret must belong to an approved
production application; keep their values outside source definitions and import
parameters.

An OAuth 401 invalidates only the rejected cached token under the existing
credential lock and retries the exact page once. Concurrent scans reuse a newer
token when another scan has already refreshed it. A second 401, a 403, or static
authorization remains terminal and preserves the current cursor.
Renewal uses cancellable verified HTTP within the caller's deadline and drains
owned cleanup before releasing its lock. Every replacement GET re-enters ordinary
pacing and adaptive request admission. Token freshness is checked after admission;
renewing an expired selection releases capacity and preserves the one 401 retry.

The source follows server-issued REST next links using the shared durable
checkpoints. Full refreshes prefer 1,000 rows per page for all seven collections;
bounded probes preserve their requested page size. These exact-source caps
remain subject to the shared page and wire response-body limits. Requests
negotiate gzip for this source; `PractitionerRole` allows larger decoded gzip
bundles up to 64 MiB while preserving the 20 MiB wire bound, and all other
collections retain the 20 MiB wire and decoded bounds.
Unsorted production pages were
observed to overlap. Starts therefore require `_sort=_id`; continuations must
retain the sort and page count and advance a server-issued `_offset` on the
exact collection by the returned entry count. Saved cursors undergo separate
scope validation on resume. The importer preserves the issued URL unchanged and refuses
malformed, unsorted or overlapping resource IDs before staging the page. The
last sorted ID is committed with each page's existing checkpoint and checked
again on resume. Retained legacy PractitionerRole checkpoints keep their issued
500-entry URL, original start hash and sorted boundary; the current full-refresh
preference does not resize a saved continuation. Earlier committed transitions
to 1,000 entries retain their validated transition proof, and native 1,000-entry
checkpoints resume without creating one. Each accepted page commits its sorted
boundary, rows and new issued continuation together. Failures retain the previous
checkpoint. Fresh-start preferences, lower request counts and other metadata
caps remain unchanged. A worker with the older 500-entry cap refuses a saved
1,000-entry cursor.

For fresh full checkpointed refreshes of this source:
- `PractitionerRole` enumerates network `Organization` resources (`type=ntwk`),
  verifies `network:missing=true` is zero and reconciles the sum of per-network
  `_summary=count` totals against the unfiltered `_summary=count` total before
  scanning nonzero network partitions in parallel (largest first, configurable
  via `HLTHPRT_ANTHEM_NETWORK_PARTITION_CONCURRENCY`, default 10, max 16) with
  strict per-network sorted-ID and network-reference validation, durable
  per-partition checkpoints, AIMD concurrency recovery after transient throttling,
  and isolated single-network reset on live mid-scan drift.
- `Location` scans concurrently from both ends (`_sort=_id` ascending and
  `_sort=-_id` descending) with an atomic meeting-point cutoff so both arms
  stop without gaps or duplicate rows while halving maximum `_offset` depth.

Sorted page pairs for all seven collections had strictly
increasing IDs and retained the issued sort. Exact collection counts are
queried via `_summary=count` during partitioned pre-census and post-checks. The sampled plans included
Medicare, Medicaid and other product codes and multiple insurer brands; those
samples do not establish complete product or geographic coverage.
Bulk Data export and Endpoint are not advertised. Metadata also advertises
Specimen, but bounded reads of Specimen and Endpoint returned HTTP 400 and
neither is acquired. The operator plan requests up to eight independent
resource scans and retains partial checkpoints when continuation recovery
would require a reset. Effective parallelism remains subject to the shared
transport, candidate-storage and connection-capacity gates, and cannot exceed
the seven supported collections; a bounded concurrent probe reached seven
successful collection requests. Bounded metadata
and collection probes establish access only; full acquisition, atomic
publication and Profile/API verification remain separate acceptance steps.

CMS requires these Provider Directory APIs to be public at the user-data level,
but payer API servers can still require app registration or API keys. The
importer supports secret-backed credentials without storing secret values in the
database. Configure either:

```text
HLTHPRT_PROVIDER_DIRECTORY_CREDENTIALS_JSON
HLTHPRT_PROVIDER_DIRECTORY_CREDENTIALS_FILE
```

`credential_config_file` can also be passed as an import parameter or CLI
`--credential-config-file` for a single run. This is intended for secret-mounted
files, not inline secret values. In dev Kubernetes the worker config points
`HLTHPRT_PROVIDER_DIRECTORY_CREDENTIALS_FILE` at:

```text
/var/run/healthcare-mrf-api/provider-directory/credentials.json
```

Create or update the optional `provider-directory-credentials` secret with a
`credentials.json` key to enable credentialed scheduled imports without
changing the schedule payload.

The JSON shape is:

```json
{
  "hosts": {
    "api.payer.example": {
      "bearer_token": "env:PAYER_DIRECTORY_BEARER_TOKEN",
      "headers": {
        "X-API-Key": "env:PAYER_DIRECTORY_API_KEY"
      },
      "query_params": {
        "client_id": "env:PAYER_DIRECTORY_CLIENT_ID"
      },
      "oauth2": {
        "token_url": "env:PAYER_DIRECTORY_TOKEN_URL",
        "client_id": "env:PAYER_DIRECTORY_CLIENT_ID",
        "client_secret": "env:PAYER_DIRECTORY_CLIENT_SECRET",
        "scope": "system/*.read",
        "auth": "basic"
      }
    }
  },
  "sources": {
    "pdfhir_source_id": {
      "api_key": {
        "header": "Ocp-Apim-Subscription-Key",
        "value": "env:PAYER_DIRECTORY_SUBSCRIPTION_KEY"
      }
    }
  }
}
```

Credential entries can be matched by `sources`, `api_bases`, `hosts`, or
`org_names`; more specific entries override defaults. Values prefixed with
`env:` are resolved from environment variables. Request credentials are only
applied to the source host, so absolute linked FHIR references on another host
do not receive payer-specific headers or query parameters. Probe metadata stores
only non-secret descriptors such as matched rule and header/query parameter
names.

Import run metrics include non-secret source-selection counters:
`source_import_sources_considered`, `source_import_sources_selected`,
`source_import_skipped_probe_not_valid`, `source_import_skipped_open_only`,
`source_import_skipped_validation_status`,
`source_import_skipped_auth_required_policy`,
`source_import_sources_selected_declared_credentialed`, and
`source_import_sources_selected_auth_required_seed`. After installing a
credential secret, these counters show whether credentialed sources moved from
probe/auth skips into selected resource imports.

The coverage audit reads the same credential config environment/file and reports
how many auth/onboarding-gated sources match a configured credential rule. It
does not print secret values, header values, query parameter values, OAuth client
secrets, or resolved tokens. Treat the `missing config` count as the credential
onboarding backlog that still blocks full Provider Directory coverage. The
`configured` count means a source matched a credential rule; the
`credential secret readiness` line separately reports how many matched rules
have all referenced `env:` variables present in the running environment.
Use `--format credential-backlog-json` to export a smaller non-secret onboarding
artifact with host/auth groups, sample payer names, source-id/API-base samples,
market impact counts for Medicare Advantage, Medicaid MCO, CHIP, and QHP
sources, and placeholder credential-rule templates.
Use `--format credential-api-bases-json` to export the complete non-secret list
of blocked API-base targets, grouped with source counts, market counts, sample
payers/source ids, and path-scoped credential-rule templates.
Use `--format credential-priority-json` to aggregate those groups by host and
rank credential onboarding targets by missing-config impact, then regulated
market coverage.
Use `--format credential-config-template-json` to generate a host-level
`HLTHPRT_PROVIDER_DIRECTORY_CREDENTIALS_JSON` starting point from the same
backlog. The template intentionally uses `env:` placeholders and `_notes`;
confirm each payer portal's token URL, scope, API-key header, and registration
terms before enabling a rule.
When a host-level rule needs review, the template also includes sample
`api_bases` credential rules for the sampled FHIR bases in that backlog group.
Use those as the safer pattern for path-scoped onboarding; increase
`--sample-limit` for broader host-template samples, or use
`--format credential-api-bases-json` when you need every blocked API-base target
from a high-volume host. Markdown reports display only the first 50
credential/onboarding groups; the JSON exports are the machine-readable source
of truth for complete onboarding. The JSON exports include `api_base_count`,
`sample_api_base_count`, and `api_base_sample_complete` so operators can see
whether the generated path-scoped rules cover every known base in that group or
only the requested sample.
Use the market counts in the backlog/template summaries to prioritize
credentials that unblock the most regulated-market coverage first.
Template entries can also include `_review` when sampled API bases or source
hosts look like portal/documentation URLs, or when one host has several known or
sampled FHIR path variants. `_review` also flags mixed host-level auth schemes such as one host
having both OAuth2 and API-key groups. In those cases, keep the generated host
rule as a starting point only; prefer `api_bases` or `sources` credential rules
unless the payer portal confirms that the same credentials and auth scheme apply
to every path on that host.
Resolve those review notes before installing the rule so credentials are bound
to the real FHIR base and not only to a public landing page.

Known payer caveat: Aetna publishes an open CapabilityStatement at
`https://apif1.aetna.com/fhir/v1/providerdirectory/metadata`, but resource reads
require a subscribed OAuth client. The importer maps Medicaid developer-portal
seed rows to `https://apif1.aetna.com/fhir/v1/providerdirectory` and records
resource-level `http_401` diagnostics until credentials are configured. Aetna's
advertised token URL is
`https://apif1.aetna.com/fhir/v1/fhirserver_auth/oauth2/token`.
For Provider Directory production client-credentials tokens, Aetna's published
token-generation guide uses scope `Public NonPII` and Basic client
authentication. Once authorized, the Medicaid base still requires NPI or name
plus location targeting. Its metadata intentionally exposes no fully-enumerable
resources, and a generic full-refresh attempt fails closed before issuing the
HTTP-400-producing collection query. This targeted Medicaid contract is
separate from the Commercial/Medicare base's unfiltered collection streams.

ALOHR / Alabama One Health Record is mixed-mode. The original seed URL
`https://alohr.esante.us/public/providers` is a public React provider-search app,
not a FHIR REST base. Its real FHIR metadata base is
`https://fhir.alabamaonehealthrecord.com/csp/healthshare/hsods/fhir/r4`, where
`metadata` is open but resource reads are auth-gated. The importer maps ALOHR
seed rows to that FHIR base and uses a source-specific GraphQL connector at
`https://api.esante.us/graphql` with tenant `alohr` to stream public provider
and organization rows into the normal Provider Directory practitioner,
organization, location, and role tables. The stable source ID continues to use
the normalized FHIR catalog base, while immutable endpoint identity also binds
the GraphQL URL, `tenantId`, stream roots, and query projections that define
acquisition. The next normal import therefore creates a fresh dataset under the
correct endpoint identity; it does not modify the previously published dataset.
The stable source alias remains on the previous serving endpoint until that
fresh dataset passes validation and is atomically published with its artifacts.
The acquisition contract contains exactly `Practitioner`, `Organization`,
`Location`, and `PractitionerRole`.

Cigna seed rows can appear through Availity non-FHIR/onboarding paths even
though Cigna publishes a public R4 Provider Directory at
`https://fhir.cigna.com/ProviderDirectory/v1`. The importer maps Cigna's
Availity `cigna/r4` seed rows to that public FHIR base so clean source refreshes
do not lose the directly importable Cigna endpoint.

Centene seed rows can point at the public partner portal catalog page
`https://partners.centene.com/apis` instead of a FHIR REST base. The portal's
public API catalog advertises `FHIR - Provider Directory` with authentication
`None`, production host `https://iopc-pd.api.centene.com/iopc/pd/`, and path
`/fhir/providerdirectory`. The importer maps those portal rows to
`https://iopc-pd.api.centene.com/iopc/pd/fhir/providerdirectory` and scans its
six populated Plan-Net collections (`A6`) sequentially using adaptive half-open
`_lastUpdated` bisection, strict `Bundle.link[self]` and UTC `meta.lastUpdated`
anti-bleed validation with isolated-concurrency retries, secondary filter
harvesting for 1-millisecond bulk-load bursts, valueless-identifier stripping
and non-Luhn NPI quarantine, latest-observation replay reduction, and post-scan
direct-GET reference closure. Runtime probes attach supported collection
predicates (since unfiltered searches return HTTP 400) and remain the authority
for reachability.

AmeriHealth Caritas seed rows can point at stale Availity paths or the stale
`https://fhir.amerihealthcaritas.com/provider-directory/` host. AmeriHealth's
developer portal publishes plan-specific Provider Directory bases such as
`https://api-ext.amerihealthcaritas.com/5400/provider-api`. The importer maps
only deterministic plan-name matches, for example `AmeriHealth Caritas DC`, to
those plan-code bases and replaces stale resource endpoint columns at the same
time. Ambiguous rows that only say `AmeriHealth Caritas` without plan/state
context stay unresolved for source-discovery review instead of guessing the
wrong plan code.
Scheduled `monthly-full` refreshes also enable supplemental catalog discovery.
That path parses AmeriHealth Caritas' official developer portal table directly
and adds each plan-specific `provider-api` base as a source row, so plans listed
there are included even when the upstream SQLite seed only has a stale generic
Availity row. Ad hoc runs can opt in with `include_supplemental_catalogs=true`
or `--include-supplemental-catalogs`.
The supplemental rows mark `https://fhir.amerihealthcaritas.com/provider-directory`
as a stale generic base replaced by the official plan-specific catalog. The
audit can therefore count those generic retest failures as recovered without
guessing which single plan-specific base an ambiguous upstream row should use
for resource import.
All six currently cataloged plan-code aliases are treated as aliases of one
shared unverified backend. They stay probe-only and cannot enter generic
resource acquisition, including after a successful live probe. Re-enabling
them requires a canonical transport identity that preserves each plan-code's
provenance and a terminal crawl of that canonical lane; this importer does not
implement shared transport identity yet.

Molina seed rows can point at the developer portal
`https://developer.interop.molinahealthcare.com` or stale retest bases such as
`https://fhir.molinahealthcare.com/provider-directory/`. The portal exposes a
working Provider Directory metadata base at
`https://api.interop.molinahealthcare.com/providerdirectory`, so the importer
maps those rows to that concrete base and records the portal and metadata URLs
in source metadata. The source uses the shared eight-resource acquisition profile,
including InsurancePlan, even when capability metadata omits collection routes.
InsurancePlan uses a broad status search. HealthcareService exhausts both
`name:missing=false` and `name:missing=true` through one durable cursor, including
when the second search resumes after a quota stop. Continuations and retained
positions must preserve the search phase. Endpoint uses a persisted-ID presence
search. The shared paginator retains both same-origin `starting_after` links and
the source-specific rewrite of `molina.sapphirethreesixtyfive.com` cursor
continuations. Source request handling and endpoint-wide completeness require
separate verification; completeness is not claimed until an unbounded exact-source
run reaches a terminal success.

The [shared Source HTTP proxy](source-http-proxy.md) can opt an exact Source and
canonical endpoint into a versioned pool of fixed proxy routes. Its policy belongs
to trusted deployment configuration; imported metadata cannot enable it. The
shared FHIR importer preserves encoded continuation URLs and keeps upstream
credentials separate from proxy credentials. Changing transport does not change
the Source identity or increase an upstream quota.

UnitedHealthcare seed rows can point at the UHC interoperability landing page
`https://www.uhc.com/legal/interoperability-apis` or stale retest bases such as
`https://fhir.uhc.com/v1/provider-directory/`. UHC publishes Provider Directory
Core metadata and open resource searches at
`https://flex.optum.com/fhirpublic/R4`, so the importer maps those rows to the
concrete FHIR base. Runtime probes still decide whether the base is reachable
from the import environment; connection timeouts stay as probe diagnostics
instead of converting a landing page into a resource import.

Optum caps broad PractitionerRole, Practitioner, Organization,
OrganizationAffiliation, and Location searches at 10,000 rows and does not
publish Bulk or an exhaustive residual search. The reviewed rooted connector
therefore starts from one immutable, published Practitioner cohort, enumerates
PractitionerRole only with exact `practitioner` searches, enumerates
OrganizationAffiliation only with exact `participating-organization` searches
for reached Organizations, and resolves reviewed references with exact direct
reads. InsurancePlan is covered by one finite bounded census whose complete
payload remains an admission witness; only plans tied to the rooted
Organization network anchors enter the published graph. The supported single-root
operation admits one sealed candidate against the exact current root, with
terminal, resource, edge, census, and budget validation before exact-selector
publication. The legacy twin-acquisition phase is disabled. Metrics keep
rooted-graph completion separate from
`collection_complete`; the latter remains false so clients and operators
cannot mistake the curated graph for an exhaustive raw endpoint crawl.

The rooted graph is registered as a distinct reviewed, manual/default-off
source and endpoint under the same explicit authority as the Practitioner
root. Operators must register this dormant pair before deploying the source
spec that names it; Profile selection fails closed even while the legacy
Practitioner variant remains the sole current dataset if either reviewed
registry coordinate is absent or changed. Its ready publication is one
immutable eight-family dataset: the exact
copied Practitioner root plus PractitionerRole, Organization,
OrganizationAffiliation, Location, HealthcareService, InsurancePlan, and
Endpoint rows. Profile selection treats the legacy Practitioner-only dataset
and the rooted combined dataset as alternative generations of one logical
input. Exactly one may be current: two current variants, or an unsupported
generic current row on either reviewed endpoint, fails selection before any
evidence SQL runs. A ready rooted generation replaces rather than unions with
the legacy source, so source-delta removal covers all evidence and NPIs that
belonged only to the prior generation.

Before submitting a fresh shared-worker operation, call the authenticated
`POST /control/v1/provider-directory/rooted-graph-operation` endpoint with
`operation_key`, `root_dataset_id`, `root_dataset_hash`,
`root_content_proof_sha256`, and `root_cohort_id`. This read-only preparation
returns exactly those fields plus `contract_id` and the derived
`publication_acquisition_id`; it starts no acquisition. The control plane
verifies this complete operation before persisting a fresh request. Replays
keep the original persisted operation without preparing another selector.

Readiness also follows every rooted successor recursively to the exact legacy
cohort and corporate official-file dataset that supplied its Practitioner set.
Rotating that official dataset makes the old legacy or rooted current row
unready immediately, even though its immutable publication remains valid
historical evidence. Profile selects no stale variant. The shared publication
lock permits only an identity-valid known stale row to be superseded by a new
legacy generation derived from the current official cohort; rooted acquisition
and publication can then continue from that ready generation. Missing,
ambiguous, cyclic, or foreign lineage fails closed.

All normalized role, organization, affiliation, service, and endpoint rows
for either dataset-scoped source are read only from the selected
`provider_directory_dataset_resource.dataset_id`. Profile never falls back to
source-wide typed tables for those sources. Location and InsurancePlan remain
retained dataset resources and exact reference/serving-relation inputs; the
current Profile schema has no standalone Location or InsurancePlan fact type,
so this publication deliberately does not invent one. Their references can
still appear in role, affiliation, membership, and service context, and a row
from another dataset cannot satisfy those joins.

The corporate UnitedHealthcare official-file source is a distinct
acquisition-configured source at `https://providermrf.uhc.com`, with source ID
`pdfhir_2754e999dd691175821ec26e`. It enters the same source resolution, probe,
grouping, progress, completion, artifact, Profile-follow-up, and cleanup
lifecycle as FHIR REST and connector-backed sources. Its source-group adapter
requires the exact reviewed catalog SHA-256, downloads missing objects
with bounded parallelism, verifies retained bytes, builds semantic facts with
bounded file-level and native range-level parallelism, and atomically
materializes InsurancePlan, Location, Organization,
OrganizationAffiliation, Practitioner, and PractitionerRole. It never
constructs `/metadata` or resource-search URLs for the file source. The
Louisiana `flex.optum.com` FHIR source remains probe-only and keeps its separate
identity.

Facility records from the corporate source stay in this same typed and Profile
pipeline. A UHC facility Organization retains the source-reported NPI, name,
facility type, phone, and payer-directory candidate addresses. Its public
Profile value uses `tax_id: null` and
`tin_status: unavailable_from_uhc_source`, because the official UHC file does
not publish a TIN. That status means unknown from UHC, not “no TIN,” and no TIN
is inferred from NPI, name, address, plan, or unrelated PTG/TiC evidence.

UHC facility plan participation is emitted as a `plan_membership` fact backed
by the exact current dataset-scoped affiliation edge. The value retains the
participating Organization, explicit InsurancePlan references, reviewed plan
scope and year, network tier/key when published, immutable file lineage, and
`relationship_type: payer_reported_provider_plan_membership`. It also carries
`ownership_status: not_asserted`; it is not proof of legal ownership, control,
employment, billing-group/TIN ownership, an exact network-bound office, or
real-time acceptance. Profile source entries retain both `endpoint_id` and
`dataset_id`, and evidence retains the concrete Organization or
OrganizationAffiliation resource ID. Stale dataset edges and self-referential
ownership-looking affiliations cannot produce these membership facts.

UHC readiness is proved in two stages. Publishing the current endpoint dataset
and typed resources is an intermediate checkpoint: it can support catalog
evidence and raw Provider Directory-backed role, candidate-address, and plan
overlays, but it is not full consumer readiness. Full acceptance additionally
requires the bounded v6 source-delta Profile cutover for that exact dataset
vector and public `/v1/npi/id/{npi}/profile` evidence for the facility
Organization, `tin_status: unavailable_from_uhc_source`, and
`relationship_type: payer_reported_provider_plan_membership`. Operators must
keep any legacy full-rebuild schedule held and dispatch only the signed,
capacity-admitted source-delta geometry; the intermediate dataset checkpoint
must never be reported as a completed UHC Profile import.

The shared network catalog reads the official dataset's existing
`uhc_canonical` admission seal and complete `source_summary_v1`; it does not
require or fabricate a generic FHIR proof. Its plan-tier projection retains the
source's exact plan scope, year and tier instead of synthesizing network
Organization references. Ordinary catalog reconciliation upgrades an older
`fhir-catalog/v1` snapshot to `fhir-catalog/plan-tier-v2` from the same retained
publication, without another provider import. Metadata availability is a
separate checkpoint: approved source bindings, exact provider-location
membership, pinned addresses and serving publication are still required before
network-filtered provider search can use those identities. Missing plan details
and unknown jurisdictions remain explicit; plan/tier labels do not establish
an employer product or nationwide network equivalence.

The official-file, Flex-cohort, formulary, and release boundaries are recorded
in [Provider-directory and formulary source acceptance](provider-directory-formulary-source-acceptance.md).

[BCBS Minnesota’s official Provider Directory](https://fhir-developer.bluecrossmn.com/provider-directory)
uses anonymous Plan-Net searches at `https://api.bluecrossmn.com/fhir/provider`
for Medicare and Medicaid providers, pharmacies and dentists. The shared importer
covers seven collections and excludes `Endpoint`. Practitioner, PractitionerRole,
Organization and OrganizationAffiliation use adaptive timestamp partitions with
`_count=0&_summary=count&_total=accurate` censuses. Unfiltered and ranged counts
must match before and after acquisition; every disjoint leaf must match its count
and both content-verification passes. Valid resource timestamp offsets are
normalized to UTC for comparison while checkpoint boundaries remain strictly UTC.

InsurancePlan, Location and HealthcareService start with the native zero-count
search response, retain its server-issued cache handle, then download bounded
500-row cached pages. Full pages advance even when the gateway omits next links;
malformed continuation decorations cannot change the retained cache or offset.
Cached row counts and any advertised totals must match distinct stored resource
IDs before checkpoint completion and completed-checkpoint reuse. Streaming scans use the same isolated
dataset count when pagination checkpoints are disabled. Expired caches fail without resetting
retained progress. The existing COPY,
candidate validation and atomic publication path remains shared. Configured
support is separate from terminal import, publication and serving verification.
Historical `/fhir/provider-directory/` aliases retain separate identities; endpoint
and product equivalence are not assumed.

Florida Blue's official Provider Directory OAS
(`https://developer.bcbsfl.com/interop/interop-developer-portal/product/758/api/749`)
declares anonymous access to seven collections at
`https://apigw.bcbsfl.com/interop/interop-developer-portal/emr/api/v1/fhir`.
The maintained source uses issued opaque next links, durable checkpoints,
200-row pages for unbounded full refreshes and shared pacing below the documented
12 requests per second. Larger requests were clamped to 200 in bounded checks;
issued continuations retain their own page size. Explicitly bounded requests
keep their requested count, subject to the source cap.
Source metadata prioritizes the largest observed collections without changing
the requested resource set or splitting a cursor chain. `Endpoint` is excluded;
an explicit zero `OrganizationAffiliation` total is allowed. The separate
metadata service
(`https://developer.bcbsfl.com/interop/interop-developer-portal/product/758/api/461`)
advertises a broader capability set and does not change the confirmed directory
base, resource scope or anonymous access. The maintained qualification probe
reads the declared `Practitioner` collection at the directory base, including
stale isolated-source qualification. Existing Availity and other catalog aliases retain their separate endpoint and product
contracts. Native plan, role and affiliation references remain the membership
evidence; bounded probes do not establish complete acquisition, publication or
Profile/API readiness.

The legacy Capital Blue Cross source at `https://providerdirectory-api.capbluecross.com/r4`
is decommissioned and returns `HTTP 503 Service Unavailable` across metadata and
collection endpoints following the issuer's October 2026 migration to 1upHealth.
Earlier probes before shutdown observed seven populated Plan-Net collections and
an empty `Endpoint` collection over verified TLS, but broad exact census requests
returned an HTTP-200 OperationOutcome requiring a search predicate. A `ge1900`
`_lastUpdated` predicate returned pageable results; populated collections rejected
`ge0001`, `_lastUpdated:missing`, and `_id:missing`, however, and the advertised
CapabilityStatement offered only read, vread, and type search, with no history or
Bulk Export operation. Because no endpoint-wide witness was available and the
legacy host is now unavailable, that legacy source remains probe-only, resource
acquisition stays disabled, and it cannot be published to Profile.

The current [official developer page](https://www.capbluecross.com/wps/portal/cap/about/developer)
lists separate 1upHealth product endpoints: Medicare at
`https://api.capitalbluecrossfhir.com/r4/public-ma` and CHIP at
`https://api.capitalbluecrossfhir.com/r4/public-chip`. These are additive
`capital-blue-cross-medicare` and `capital-blue-cross-chip` source contracts;
they do not replace the legacy identity or establish commercial coverage.
Both configure all eight directory collections through the common REST importer,
with seven expected nonempty collections and an independently empty `Endpoint`.
Unfiltered searches and successive issued continuations work anonymously in
bounded checks; pages are capped at 100. `_summary=count` also returns resources,
so it is not a count-only transport. The advertised generic CapabilityStatement
and registration notice do not establish an OAuth requirement for these public
directory routes. Bulk Export is not enabled or proven for either product.

The source metadata opt-in `provider_directory_pagination_same_collection`
requires next links to retain the current collection path in addition to the
common HTTPS origin checks. It preserves opaque query bytes and participates in
the durable checkpoint and publication contract identities. Acquisition forces
the existing verified-TLS asynchronous session, preserves query bytes at the HTTP
boundary and refuses redirects; standalone calls without an anonymous session
fail closed. The companion opt-in `provider_directory_pagination_gzip` asks
for gzip on those same-collection requests; sources without it keep their
existing request options, and the decoder keeps the existing response size
limits. The products use
existing candidate storage, checkpoints, adaptive throttling, bounded COPY and
atomic publication; no synthetic offsets or timestamp filters are configured.
Normal acquisition requests up to eight independent resource cursors per source,
subject to the existing global admission and durable-storage gates. The scoped
`provider_directory_resource_fetch_order` orders a first crawl by observed collection
size; existing published-count estimates take precedence on later acquisitions.
Bounded
access and paging checks do not establish completed acquisition, validated
publication, Profile/search readiness or network participation. Only native plan,
role and affiliation references can establish network evidence; an Organization
alone does not establish membership.

SCAN Health Plan seed rows can point at the developer portal
`https://developer.scanhealthplan.com`. The portal's embedded Provider Directory
OpenAPI spec advertises `https://providerdirectory.scanhealthplan.com` as the
FHIR server, and `/metadata` returns an InterSystems FHIR CapabilityStatement.
The importer maps SCAN portal rows to that FHIR base. Broad unfiltered resource
searches can return `SearchTooCostly`; the observed `family=MA` request returns
HTTP 413 `SearchTooCostly`. The fixed prefix partitions do not adaptively
subdivide a shard that reaches its limit, so endpoint discovery is resolved but
full resource harvesting is not yet verified.
The importer partitions SCAN `Practitioner` and `Organization` searches by
two-letter name/family prefixes and `Location` searches by one-letter name
prefixes. `PractitionerRole` is not fetched through the broad paged fallback.
When SCAN roles are requested with practitioners, organizations, or locations,
the importer reverse-lookups roles from those fetched resource ids, such as
`PractitionerRole?practitioner=Practitioner/{id}`, and records
`scan_practitioner_role_requires_reverse_lookup` only when no seed resources are
available for that reverse lookup. The reverse-lookup path uses the same
streaming flush behavior as direct resource reads and honors the configured
`linked_resource_deadline_seconds`; when the deadline is reached, stale cleanup
for SCAN roles is skipped because the resource is incomplete.

## Versioned directories with capped searches

An explicitly configured `versioned_search_limit` enables capped time chunks
inside the existing last-updated acquisition path. The collection must be an
unfiltered anonymous HTTPS search on an R4 server advertising versioned create
and update interactions, whose REST contract populates `meta.lastUpdated`.
This requirement is checked before and after acquisition. Every returned record
must have a valid timestamp inside its half-open window. Name prefixes are not
used, so missing names, punctuation and non-Latin names remain included.

Exact-zero count witnesses before the configured start and at or after the
root's frozen end are required before acquisition and after the final leaf
recount. Nonempty, unknown or errored tails prevent completion. A recognized
`SearchTooCostly` response retains a lower bound, not a fabricated exact total.
A transport timeout can subdivide an uncounted window without asserting its
size. Authentication failures, throttling and unrelated errors retain their
normal handling. Windows that cannot be subdivided fail closed.

Every leaf requires an exact count below the configured chunk ceiling, complete
sequential issued cursors, two equal content passes and an unchanged final
count. The leaf sum must reconcile with both passes and the staged candidate.
The separately reported capped census never substitutes that sum for an
unfiltered server total. Durable checkpoints include the contract and split
evidence; earlier exact-census contracts retain their existing identity.

Eligible anonymous time partitions share up to eight chunk-download slots per
source, subject to the source and HTTP transport caps. Remaining resources can
claim freed slots, including all eight when only one collection remains. A slot
stays occupied until its fetched pass is durably committed, bounding completed
buffers as well as active downloads. Each resource keeps its existing checkpoint
writer, ordered content passes and sequential issued cursors. Request pacing,
adaptive throttling, cancellation and retained-resume checks still apply.

Stopped partition upgrades need both the API ancestry check and the worker's
checkpoint verifier. The API reuses stored strategy audit, unchanged acquisition
inputs, completed ordinary companions and a fresh worker-stop check; native
Source validation still checks the complete retained input and census. Ordinary
canceled REST, missing strategy evidence and canceled proxy chains remain
ineligible. Deliver both qualified images before continuing the retained run.

MVP's direct Provider Directory configures this path for Organization, Location,
PractitionerRole and Practitioner, with chunks of at most 10,000 rows and
100-row pages. The other four advertised collections use the ordinary REST
path. Source metadata is distinct from the older transport alias and does not
infer product, state or network participation. Publication and downstream
Profile/API readiness require their ordinary validation gates.

## Self-Harness

Run the parser-only harness:

```bash
./.venv/bin/python scripts/research/provider_directory_fhir_harness.py
```

Run the disposable SQL typing harness before deploys that change artifact
publishing SQL. It creates a temporary schema, executes the generated
address-key batch SQL through SQLAlchemy's asyncpg dialect with null keyset
parameters, and drops the schema:

```bash
./.venv/bin/python scripts/research/provider_directory_fhir_harness.py \
  --sql-typing \
  --db-host 127.0.0.1 \
  --db-port 5440 \
  --db-database mrf_test \
  --db-user nick
```

Run a bounded local DB-backed CLI case:

```bash
HLTHPRT_DB_HOST=127.0.0.1 \
HLTHPRT_DB_PORT=5440 \
HLTHPRT_DB_USER=nick \
HLTHPRT_DB_DATABASE=mrf_dev \
HLTHPRT_TEST_DATABASE_SUFFIX=_test \
./.venv/bin/python scripts/research/provider_directory_fhir_harness.py \
  --local-cli \
  --seed-db-path /tmp/provider-directory-db/data/provider_directory.db \
  --retest-results-path /tmp/provider-directory-db/data/retest_results.json \
  --limit 10 \
  --import-resources \
  --resources InsurancePlan,Practitioner \
  --include-credentialed \
  --resource-limit 10 \
  --linked-resource-limit 25 \
  --page-limit 1 \
  --no-publish-artifacts
```

Run the scheduled-shape monthly harness against a disposable database when
checking the monthly command surface. `--no-cli-test-mode` intentionally omits
the importer's `--test` flag, while the explicit limits keep the run bounded.
`--coverage-audit` runs the pod-safe coverage audit against the same
`HLTHPRT_DB_*` target after the import:

```bash
createdb -h 127.0.0.1 -p 5440 -U nick mrf_pd_harness_monthly

HLTHPRT_DB_HOST=127.0.0.1 \
HLTHPRT_DB_PORT=5440 \
HLTHPRT_DB_USER=nick \
HLTHPRT_DB_DATABASE=mrf_pd_harness_monthly \
./.venv/bin/python scripts/research/provider_directory_fhir_harness.py \
  --local-cli \
  --coverage-audit \
  --no-cli-test-mode \
  --refresh-preset monthly-full \
  --include-supplemental-catalogs \
  --import-resources \
  --no-stale-cleanup \
  --no-publish-artifacts \
  --source-query Cigna \
  --limit 5 \
  --resources InsurancePlan,PractitionerRole,Practitioner,Organization,Location \
  --resource-limit 10 \
  --page-limit 1 \
  --page-count 10 \
  --linked-resource-limit 20 \
  --linked-resource-deadline-seconds 30 \
  --stream-batch-size 100 \
  --source-concurrency 1 \
  --retest-results-url https://raw.githubusercontent.com/hltiunn/provider-directory-db/main/data/retest_results.json

dropdb -h 127.0.0.1 -p 5440 -U nick mrf_pd_harness_monthly
```

When validating a completed artifact-publishing run rather than a bounded
resource smoke, replace the pod-safe audit with the serving-readiness gate:

```bash
./.venv/bin/python scripts/research/provider_directory_fhir_harness.py \
  --coverage-audit \
  --coverage-audit-full \
  --coverage-audit-require-serving-ready \
  --coverage-audit-fast-serving-readiness \
  --db-host 127.0.0.1 \
  --db-port 5440 \
  --db-database mrf_dev \
  --db-user nick
```

That command fails when `serving_readiness.status` is not `ready`. Use it only
after the Provider Directory resource import, address/unified refresh, network
catalog publish, and PTG corroboration steps have completed.

Reports are written to:

```text
reports/provider-directory-fhir/run-<timestamp>/report.json
reports/provider-directory-fhir/run-<timestamp>/report.md
```

`report.md` includes a **Coverage Audit Readiness** section for coverage-audit
cases. Use it as the first triage point after a monthly proof run: it lists the
serving-readiness status, failed required checks, and phone row coverage. A
`searchable_phone_overlay` failure means Provider Directory data imported, but
the serving artifacts still cannot support provider phone search.

## Coverage Audit

After a manual or scheduled import, run the coverage audit to verify source
coverage, resource yield, address-key usefulness, PTG overlap, and unresolved
network refs:

```bash
./.venv/bin/python scripts/research/provider_directory_coverage_audit.py \
  --host 127.0.0.1 \
  --port 5440 \
  --database mrf_dev \
  --schema mrf \
  --retest-results-path /tmp/retest_results.json \
  --format markdown
```

The full report keeps exact aggregate coverage under
`source_resource_coverage_summary` and separately emits bounded per-source
checks under `source_semantic_readiness_summary`. By default, the semantic
section checks every source ID in the validated endpoint-acquisition manifest;
`--semantic-source-manifest` can select another validated manifest. The report
retains maintained IDs that are missing from `provider_directory_source`
instead of silently replacing them with unrelated catalog rows.

Semantic readiness verifies that downloaded resources produce valid NPIs,
canonical addresses, usable phones and coordinates, resolved direct or
HealthcareService-mediated role/location links, named network evidence, and a
provider/plan association. A provider/plan association can be either a direct
vendor `PractitionerRole.insurancePlan` reference or the standard Plan-Net path
`PractitionerRole.network -> Organization <- InsurancePlan.network`. Direct
and network-derived associations remain separate diagnostics so derived plans
do not masquerade as raw FHIR references. Each source-keyed `EXISTS` probe
inspects at most 1,000 rows per source and resource table, including the
network catalog bridge check.

When `--retest-results-path` is present, the audit checks that every
`valid`, `valid_non_fhir`, and `auth_required` retest endpoint is covered by
the current normalized `provider_directory_source` catalog or by an intentional
source override redirect. Missing retest endpoints are emitted as gaps with
importable and credential-gated counts split out.
The audit also groups non-importable retest failures, such as `unreachable` or
`not_found`, into a Retest Source Discovery Backlog. Rows that were normalized
and deduped behind a richer seed source still count as recovered through
`provider_directory_equivalent_api_bases`; unresolved hosts stay visible as
endpoint-discovery work instead of disappearing during dedupe.

## Runtime Contract Preflight

For the default-off versioned stale-root operator, use the dedicated
[terminal root retirement runbook](provider-directory-terminal-root-retirement.md).

Before building or accepting a dev image for the monthly Provider Directory
chain, run the no-DB runtime contract preflight:

```bash
./.venv/bin/python scripts/smoke/provider_directory_runtime_contract.py
```

It verifies the actual Click CLI exposes `--refresh-preset` and
`--include-supplemental-catalogs`, the coverage audit exposes
`--fast-serving-readiness` and `--require-serving-ready`, the control importer
registry publishes `refresh_preset=monthly-full`, and the monthly preset enables
supplemental catalogs. The JSON form is useful in deployment logs:

```bash
./.venv/bin/python scripts/smoke/provider_directory_runtime_contract.py --format json
```

Every audit report includes `serving_readiness`. This is the post-import gate:
it checks that the source catalog is seeded, FHIR resource rows were imported,
Provider Directory addresses are searchable by address key and phone with
retained FHIR source ids, network catalog rows are published when network refs exist, and PTG
corroboration/network-name overlap is present when the corresponding PTG data
exists. `--pod-safe` intentionally skips unified-address, PTG, and network
sections, so only the source/resource checks are required in that mode. Run a
full audit from the dev host or a dedicated worker before treating a monthly
refresh as serving-ready.

Use `--require-serving-ready` when the audit should fail the surrounding job or
schedule check instead of only reporting readiness:

```bash
./.venv/bin/python scripts/research/provider_directory_coverage_audit.py \
  --host 127.0.0.1 \
  --port 5440 \
  --database mrf_dev \
  --schema mrf \
  --format markdown \
  --require-serving-ready
```

When the gate runs near an API pod or while imports are active, add
`--fast-serving-readiness`. That mode uses bounded existence probes for
Provider Directory searchable-address readiness instead of exact
`entity_address_unified` aggregate counts, so it proves the serving path is
populated without scanning the whole serving table. Use the exact audit from a
worker/dev host when coverage totals are needed.

In dev Kubernetes, stream a pod-safe source/resource audit into the healthcare
pod so it uses the deployed DB connection secrets without printing them. Keep
the heavier unified-address, PTG, and network-resolution sections disabled in
the API pod; run the full audit from the dev host or a dedicated worker context.

```bash
sudo k3s kubectl -n mrf-dev exec -i deploy/healthcare-mrf-api -- \
  venv/bin/python - --schema mrf --format markdown \
  --pod-safe \
  --statement-timeout-ms 30000 \
  < scripts/research/provider_directory_coverage_audit.py
```

Generate the non-secret credential onboarding artifact from the same deployed
environment:

```bash
sudo k3s kubectl -n mrf-dev exec -i deploy/healthcare-mrf-api -- \
  venv/bin/python - --schema mrf --format credential-backlog-json \
  --pod-safe \
  --statement-timeout-ms 30000 \
  < scripts/research/provider_directory_coverage_audit.py \
  > provider-directory-credential-backlog.json
```

Generate a fill-in credential config template from the same backlog:

```bash
sudo k3s kubectl -n mrf-dev exec -i deploy/healthcare-mrf-api -- \
  venv/bin/python - --schema mrf --format credential-config-template-json \
  --pod-safe \
  --statement-timeout-ms 30000 \
  < scripts/research/provider_directory_coverage_audit.py \
  > provider-directory-credentials.template.json
```

Generate a prioritized host-level onboarding list:

```bash
sudo k3s kubectl -n mrf-dev exec -i deploy/healthcare-mrf-api -- \
  venv/bin/python - --schema mrf --format credential-priority-json \
  --pod-safe \
  --statement-timeout-ms 30000 \
  < scripts/research/provider_directory_coverage_audit.py \
  > provider-directory-credential-priority.json
```

Validate a candidate credential config file without changing the deployed
worker environment:

```bash
sudo k3s kubectl -n mrf-dev exec -i deploy/healthcare-mrf-api -- \
  venv/bin/python - --schema mrf --format markdown \
  --pod-safe \
  --credential-config-file /path/in/pod/provider-directory-credentials.candidate.json \
  --statement-timeout-ms 30000 \
  < scripts/research/provider_directory_coverage_audit.py
```

The override is audit-only. When `--credential-config-file` is provided, the
audit evaluates that file by itself and does not merge in live
`HLTHPRT_PROVIDER_DIRECTORY_CREDENTIALS_JSON` or
`HLTHPRT_PROVIDER_DIRECTORY_CREDENTIALS_FILE` values.

The report is intentionally gap-oriented. Treat these as recurring operational
signals:

- auth-required sources need credential/registration handling before they can
  contribute full provider coverage. Sources that declare OAuth/API-key access
  and return non-FHIR onboarding HTML without configured credentials are
  classified here instead of as public `valid_non_fhir` endpoints.
  Known onboarding gateway hosts, such as Availity and Centene partner
  portals, are treated the same way when they return non-FHIR HTML without an
  applied credential.
- `credential config coverage` shows how many auth/onboarding-gated sources
  currently match secret-backed credential rules in the running environment.
  A high `missing config` count means the next coverage work is credential
  onboarding, not parser or source discovery work.
- `credential secret readiness` shows whether the matched credential rules are
  deploy-ready in the current environment. A rule that references missing
  `env:` variables is counted as configured but not secret-ready.
- `probe timeout backlog` groups source metadata probes that exceeded the
  per-source hard deadline by host/auth type. Treat large timeout groups as
  endpoint discovery or resolver tuning work. During ad hoc local/dev probes,
  `HLTHPRT_PROVIDER_DIRECTORY_SOURCE_PROBE_HARD_TIMEOUT` can cap one source's
  total metadata-probe time, while
  `HLTHPRT_PROVIDER_DIRECTORY_PROBE_FLUSH_EVERY` controls how often completed
  source/capability probe rows are persisted. Normal full probes flush
  periodically so one slow host does not hide all completed probe results.
- `valid_non_fhir` should be read together with the audit's
  `non-FHIR credential/gateway responses` line. If nearly all `valid_non_fhir`
  rows are credential/gateway responses, the next coverage work is credential
  onboarding rather than broad source URL discovery.
- `valid_non_fhir` sources should be reviewed as source-catalog cleanup or
  payer-specific endpoint discovery work.
- Provider Directory rows without `address_key` are not usable for canonical
  address search or pricing address corroboration.
- `plan/network context` counts sources with imported `InsurancePlan` rows,
  sources that expose network refs on plans/roles/affiliations, and how many of
  those refs resolve to FHIR network `Organization` names. Use this before PTG
  matching to tell whether missing overlap is caused by missing plan/network
  data or by name normalization/matching.
- unresolved network refs mean the payer exposed a network reference but the
  imported FHIR resources did not resolve it to an `Organization` name/alias.
- PTG rows with Provider Directory network refs but no resolved network-name
  match are address-corroborated only; they are not yet full network-location
  evidence.

## Schedule

A typical monthly schedule runs at `20 1 5 * *` America/Chicago. The default parameters probe the full seed
catalog, include the upstream `provider-directory-db` retest snapshot
supplement, include credentialed/auth-required sources when credentials are
configured, run a full resource refresh (`resource_limit=0`,
`resource_deadline_seconds=21600`, `linked_resource_limit=0`,
`linked_resource_deadline_seconds=1800`, `page_limit=0`, `page_count=100`,
`stream_batch_size=5000`, `bulk_export=true`, `source_concurrency=1`). The
acquisition schedule also sets `stale_cleanup=false`,
`publish_artifacts=false`, `publish_after_acquisition=false`, and
`publish_corroboration=false`. This keeps remote acquisition resumable and
separate from the later projection and artifact-publication schedules. The
acquisition schedule enables durable unbounded Aetna Commercial Bulk Data when
the credentialed endpoint advertises a supported export operation.
The importer will not enable unbounded Aetna Bulk if stale deletion or artifact
publication is folded back into the acquisition run. Paged fallback remains
available before a Bulk job is accepted, and accepted jobs must resume from the
stored status/manifest checkpoint instead of creating a mixed snapshot.
The importer may cap `_count` below the schedule-level `page_count` for a
specific payer/resource when the live FHIR server is known to misbehave at
larger page sizes. Aetna Commercial caps all seven supported collections at 30.
Michigan's legacy InteropStation identity normalizes to the public MHB upstream.
On 2026-09-03, `PractitionerRole?_count=25` and its exact advertised next link
both returned 25 rows within the 20 MiB response cap. Acquisition replays each
server-issued opaque link with durable checkpoints; it never synthesizes
`_getpagesoffset`, because live comparison proved that a synthetic offset can
skip rows or return a false-empty Bundle. The five verified M5 collections are
acquisition-configured, while terminal exhaustive acquisition and publication
proof remain separate gates. Future source-specific caps can also be carried in
source `metadata_json.provider_directory_resource_page_count_caps` without
changing the monthly schedule.
The external scheduler also runs a follow-up artifact-only Provider Directory
run after the monthly `entity-address-unified` Provider Directory partial
projection. That run uses `publish_artifacts_only=true` and
`publish_corroboration=true`, and requires both the full FHIR refresh and the
projection to have succeeded within the 24-hour same-cycle window before
rebuilding the table-backed PTG corroboration relation. This keeps served PTG
network-name and `InsurancePlan` evidence aligned with the latest unified
address rows instead of publishing the expensive corroboration join before the
projection has caught up.
Full-refresh source catalog syncs also prune source rows that disappeared from
the current upstream catalog, but only for unfiltered `full_refresh` +
`stale_cleanup` runs that include the supplemental `retest_results` catalog.
Filtered payer smokes, limited runs, and seed DB-only refreshes never delete
source catalog rows. This keeps credential-gated retest aliases from being
removed just because an optional supplemental catalog was omitted from a manual
refresh. Seed-only catalog refreshes preserve existing live probe state until
the probe phase updates it.
During artifact publishing, Location address-key stamping uses bounded keyset
batches even when scoped through the full-refresh seen-stage table. Location
address archive publishing uses the same seen-stage/current-run scope when
building its temporary stage table, so the monthly run avoids broad
`provider_directory_location` publish scans for unchanged rows.

A typical dependent schedule runs `entity-address-unified` at `20 2 5 * *`
America/Chicago with
`refresh_mode=provider-directory-partial`,
`provider_directory_partial_scope=latest-run`,
`serving_only_refresh=true`, and `publish=true` so Provider Directory FHIR rows
become visible in provider/address search without rebuilding the heavier
support/provenance tables on each Provider Directory refresh. The schedule
requires the latest `provider-directory-fhir` success before it can fire, so the
partial projection follows the refreshed source/run scope instead of running
against stale Provider Directory data.

The provider-directory partial refresh is scoped by default
(`provider_directory_partial_scope=latest-run`). It discovers the latest
completed Provider Directory source set from
`provider_directory_source.metadata_json.last_resource_import` and filters the
FHIR practitioner-role, organization-affiliation, and direct Organization-address
paths by source/run before building affected address groups. This keeps the monthly partial patch from
re-running the full Provider Directory relationship graph. For a deliberate
unscoped rebuild, pass `provider_directory_partial_scope=all`, or pass
`provider_directory_run_id` / `provider_directory_source_ids` explicitly for a
known run. Use `provider_directory_source_batch_size` (or
`--provider-directory-source-batch-size` for manual CLI launches) to tune source
batching; `0` disables source batching for deliberate one-off runs.

Apply the current forward migration atomically before using the updated Source custody checks.
The nullable transaction stamp preserves existing revision history; an unstamped baseline does
not prove a fresh archive mutation. Serving snapshot rollback is independent of binary or
schema downgrade compatibility.
