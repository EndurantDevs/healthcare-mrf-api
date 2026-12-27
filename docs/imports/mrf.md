# MRF Import

## Purpose
Imports marketplace-oriented issuer, plan, formulary, plan network, and transparency metadata used by the ACA / exchange side of the API.

## Source Websites
- CMS Exchange Public Use Files: <https://www.cms.gov/marketplace/resources/data/public-use-files>
- CMS state-based exchange public use files: <https://www.cms.gov/marketplace/resources/data/state-based-public-use-files>

## Start Command
```bash
python main.py start mrf
```

## Workers
```bash
python main.py worker process.MRF --burst
python main.py worker process.MRF_finish --burst
```

Concurrency notes:

- `HLTHPRT_MAX_MRF_JOBS=16` means one `process.MRF` worker process can run up to 16 jobs concurrently.
- Dev-server full imports pair this with `HLTHPRT_MRF_QUEUE_READ_LIMIT=512`.
- It does not start 8 separate OS worker processes.
- Production-style/dev-server runs should launch separate `process.MRF --burst`
  worker processes as well as setting the per-process concurrency limit.
- `HLTHPRT_MAX_MRF_FINISH_JOBS=1` should be used for `process.MRF_finish`;
  the finish queue has one shutdown job and extra ARQ slots only contend on the
  same lock.
- `HLTHPRT_MRF_PLAN_FLUSH_ROWS`, `HLTHPRT_MRF_PROVIDER_FLUSH_ROWS`, and
  `HLTHPRT_MRF_FORMULARY_FLUSH_ROWS` control DB write batch sizes. The intended
  dev/full-import defaults are 2000, 50000, and 50000.
- Large top-level JSON arrays can be split into parser sub-jobs before loading.
  `HLTHPRT_MRF_FILE_CHUNKING=providers,formularies` is the default. Use `all`
  to include plan files, or `off` to keep the legacy one-job-per-file behavior.
- `HLTHPRT_MRF_CHUNK_TARGET_MB=256` and `HLTHPRT_MRF_CHUNK_MIN_MB=512` tune
  chunk fan-out. Files below the minimum stay single-job.
- The finish worker tracks queued parser/chunk jobs in Redis and requeues
  itself while work is still running. `HLTHPRT_MRF_FINISH_REQUEUE_SECONDS` and
  `HLTHPRT_MRF_FINISH_MAX_REQUEUES` control the wait cadence and cap.
- An external orchestrator should retain `metrics.mrf_resource` for chunked/full runs so
  future scheduler decisions can split MRF work into memory classes without
  changing the admin API. For now MRF chunks stay on `arq:MRF`.
- On full-source runs, older finish code spent most of its time recomputing
  canonical keys on `mrf_address_evidence`. The current path stamps
  `mrf_address` first, then propagates matching evidence keys from the
  aggregate table via `(npi, type, checksum)` and identical address fields.
  Residual evidence rows fall back to direct stamping.
- `HLTHPRT_ADDRESS_CANON_REPAIR_EXISTING=true` is reserved for one-time
  canonicalizer repairs. Normal finish runs leave it unset/false so parent and
  evidence stamping only fills missing `address_key` values.
- To launch 16 actual worker processes locally, use the helper script:

```bash
support/run_mrf_parallel.sh --workers 16 --import-id 20260405
```

Test-schema smoke run:

```bash
support/run_mrf_parallel.sh --test --workers 16 --import-id 20260405
```

## Manual Finish
```bash
python main.py finish mrf
```

## Test Mode
```bash
python main.py start mrf --test
```

## Single plan year

Set `HLTHPRT_MRF_PLAN_YEAR` to the required plan year and override the PUF
catalog with `HLTHPRT_CMS_PUF_CATALOG_FILE` when a custom issuer index or
transparency source list is needed. The importer keeps matching plan, provider,
and formulary entries, and selects matching plan attributes and rate-review
filings. Configure the `plan_transparency` section separately because its
release year can differ from the year covered by the data. Use an empty
`plan_transparency` list when no in-scope release is available.

## Main Outputs
Examples of canonical outputs populated by this pipeline include:

- `issuer`
- `plan`
- `plan_formulary`
- `plan_benefits_marketplace`
- `plan_transparency`
- `plan_drug_raw`
- `plan_npi_raw`
- `plan_network_tier_raw`
- `mrf_address`
- `mrf_address_evidence`
- import history and import logs

## Snapshot boundary

MRF result archives exclude the shared `log` diagnostics table. Ordinary MRF and
PTG logging and API log readers keep using that local table; receiving an archive
does not replace its rows. Diagnostic writes do not change MRF result authority,
while writes to the result relations still invalidate the captured generation.

Archives with the earlier log-bearing table inventory are rejected, not silently
adapted. The revision migration removes the diagnostic OID from legacy generation
identity without marking that history revision-tracked. Existing publication
receipts require a new genuine publication before guarded archive capture.
Downgrade refuses to reconstruct a removed historical diagnostic identity.

## Notes
- This is one of the original marketplace ingestion pipelines in the repo.
- It works from configured CMS marketplace PUF families rather than one fixed file.
- It is broader than the dedicated `plan-attributes` import and is responsible for several marketplace-facing objects.
- `plans.json benefits[*]` are normalized into `plan_benefits_marketplace` while the original raw payload remains on `plan.benefits`.
- `providers.json addresses[*]` are normalized into `mrf_address` using the same `(npi, type, checksum)` address identity pattern as `npi_address`.
- Exact marketplace address provenance is preserved in `mrf_address_evidence`, including issuer id, issuer name, import id, import date, source file URL, and source record id.
- Aggregated address rows in `mrf_address` expose summary provenance arrays such as `source_issuer_ids`, `source_issuer_names`, `source_import_ids`, `source_import_dates`, and `source_urls`.

## NPI source details

NPI responses keep the default generic `mrf` address source. Request
`include_sources=true` to add exact address-local issuer details from
`mrf_address_evidence`:

```json
{
  "address_sources": ["nppes", "mrf"],
  "mrf_source_count": 2,
  "mrf_sources": [
    {
      "source": "mrf",
      "issuer_name": "Bluebird Health Plan",
      "source_name": "Bluebird Health Plan (issuer 22222)",
      "issuer_ids": [22222],
      "source_urls": ["https://bluebird.example/providers.json"]
    },
    {
      "source": "mrf",
      "issuer_name": "Northstar Health Plan",
      "source_name": "Northstar Health Plan (issuer 11111)",
      "issuer_ids": [11111],
      "source_urls": ["https://northstar.example/providers.json"]
    }
  ]
}
```

One independent source means one lower-cased, trimmed issuer name, matching the
repository's existing MRF independence rule. Issuer IDs, network tiers, years,
import runs, and URLs do not create extra sources; issuer IDs and distinct URLs
are sorted aliases on that issuer. Public URL aliases omit credentials, query
strings, fragments, and non-HTTP locations. Missing or stale address keys do
not emit inferred source details.
