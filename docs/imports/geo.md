# Geo Lookup Import

## Purpose
Loads the repository-bundled ZIP lookup support table used for city/state/ZIP normalization and local radius workflows.

## Source
- Repository support file under `support/zip/`

## Start Command
```bash
python main.py start geo
```

## Optional File Override
```bash
python main.py start geo --file /path/to/geo_city_public.csv
```

## Main Outputs
- `geo_zip_lookup`

## Publishing a replacement

The queued source worker reads the bundled file, loads a separate table, verifies its
contents, and builds its indexes before publication. The worker exchanges the two tables
in a single transaction. If a reader holds the serving table open, the worker retries
the exchange with a bounded delay. The completed run records the preceding table's
schema and generation in `metrics.retained_predecessor` for rollback.

Set `HLTHPRT_GEO_SOURCE_WORKER_IMAGE` to an image digest that provides
`/usr/local/bin/reference-source-worker` when launching a dedicated geo worker.

## Notes
- This import does not fetch external data during runtime.
- It is used by ZIP-aware provider search, local benchmark expansion, and other geo features.
