# Readability Budget

This repo uses `scripts/readability_budget.py` to report readability debt and
block new function-level and architecture debt.

## Rules

- Do not add inline suppression comments such as `# noqa`, `# type: ignore`,
  `# ty: ignore`, `# pylint: disable`, or Rust `#[allow(...)]`.
- Use names that tell the human what role a value plays. Avoid generic
  function names, vague long-scope locals, one-letter names outside tiny scopes,
  and names that shadow Python builtins.
- Do not distinguish one-item and multi-item functions only with a trailing
  plural. Keep the singular entity name for one item and add explicit
  cardinality or a collection verb for many items, such as `refresh_node_health`
  and `refresh_all_node_health` rather than `refresh_nodes_health`.
- Reserve `readability.confusable_function_name_exceptions` for externally
  defined protocols that require both spellings. Entries are exact stable
  finding IDs, not broad name-pattern exemptions.
- Boolean names should read as predicates: `is_*`, `has_*`, `should_*`,
  `can_*`, `needs_*`, `supports_*`, or equivalent.
- Collection names should reveal their shape: plural names for lists/sets.
  Dictionary naming markers are no longer enforced on dict literals.
- Long (`>= 60` lines) or non-trivial public (`>= 15` lines, excluding
  `@property` methods and nested helpers) functions should have a contract
  docstring, not comments that merely repeat the next line.
- Fix warnings with clearer code, narrower types, smaller functions, or better
  tests.
- Exclude generated, cache, build, local data, or runtime artifact paths only in
  `readability-budget.json`.
- Keep importers decomposed by source discovery, download, parse, stage, publish,
  and materialize phases.
- Do not add facade/module attribute injection, namespace-copy loops,
  `sys.modules[...].__dict__.update(...)`, or non-allowlisted `__module__`
  rewrites. Intentional public contract-name rewrites use
  `readability.module_attribute_injection_allowlist` entries in
  `<relative path>:<name>` form.
- Do not add numbered `*_part_NN.py`, `*_part_NN.ts`, or `*_part_NN.tsx`
  modules. Rust code also rejects paired `*_a.rs`/`*_b.rs` modules and split
  test `include!(...)` files.

## Thresholds

- Product Python files over 1,500 lines and Rust product files over 1,500
  non-test lines are recorded under `oversized_files`. Existing entries are
  grandfathered in `readability-baseline.json`, while new or newly crossed
  product files over 1,500 lines fail the check. Rust product files between
  801 and 1,500 non-test lines remain soft warnings under `long_files`; lines
  inside inline `#[cfg(test)] mod ...` blocks and files referenced exclusively
  under `#[cfg(test)]` module trees (plus integration tests under
  `support/ptg2_scanner/tests/`) do not count toward the Rust file-length
  budget. Migration scripts under `alembic/versions/` are excluded from the
  readability budget (while remaining governed by CI Ruff lint and formatting),
  and `alembic/env.py`, tests, and scripts still receive Python function rules
  (without file-length blocking).
- Product packages under `api`, `db`, `process`, `public_evidence`, and
  `service` are capped at 25 direct Python module files per directory
  (excluding `__init__.py`) under `package_fan_out`. Existing flat directories
  above 25 files are grandfathered by directory identity so ongoing
  decomposition moves cause no churn, while clean and newly created
  subpackages cannot grow past 25 direct Python modules.
- A product file that was already over 5,000 raw lines at the base revision may
  not grow. The checker discovers these files from the configured product roots
  and compares each file with the exact base revision, including across renames.
  At this policy transition the set is:

  - `process/provider_directory_fhir.py`
  - `support/ptg2_scanner/src/main.rs`
  - `api/ptg2_serving.py`
  - `process/mrf_source_discovery.py`
  - `api/endpoint/npi.py`
  - `process/entity_address_unified.py`
  - `api/endpoint/pricing.py`
  - `support/ptg2_scanner/src/provider_graph_v4.rs`
  - `process/ptg.py`
  - `db/models/_legacy.py`
  - `process/ptg_parts/ptg2_shared_snapshot_publish.py`
  - `api/ptg2_db_sidecars.py`
  - `process/florida_mqa_profile.py`
- Python functions over 60 lines are reported.
- Python nesting deeper than 4 control-flow levels is reported.
- Inline suppressions are reported and blocked when new.
- Naming and decomposition debt is reported for generic function/class names,
  vague local variable names in long scopes, boolean-name mismatches, builtin
  shadowing, confusable singular/plural function names, collection-name
  mismatches, one-letter names, too many parameters,
  too many locals, global/nonlocal state, missing contract docstrings, placeholder
  bodies, and noisy comments.

Existing debt IDs, including grandfathered `oversized_files` and
`package_fan_out` entries as well as soft Rust `long_files` overruns, are
stored in `readability-baseline.json`. Soft Rust `long_files` overruns (801 to
1,500 non-test lines) remain visible but do not fail a change. New function,
naming, suppression, global-state, placeholder, contract-docstring,
module-injection, split-module, oversized-file (> 1,500 lines), and
package-fan-out (> 25 direct Python modules) findings do fail, as do complexity
growth on grandfathered functions and line growth on files over 5,000 lines.
Debt reduction is scheduled refactor work, not a per-PR tax.

When the rules intentionally change, regenerate the baseline in the same
change:

```bash
python scripts/readability_budget.py --write-baseline
```

Standalone report and baseline check (the CI quality gate supplies `--base`
for the huge-file growth check):

```bash
python scripts/readability_budget.py
```
