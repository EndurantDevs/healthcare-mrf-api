# Clinician name matching

`process.clinician_name_matching` compares a clinician with the legal and
recorded alternate names of an individual NPPES candidate. Directory imports
and candidate searches can use the same operations.

Prepare structured fields with `prepare_clinician_name(last_name, first_name,
middle_name=None)`, or parse a complete display name with
`parse_clinician_search_name(text)`. The parser accepts both “Last, First Middle”
and “First Middle Last”. A terminal credential such as “M.D.” is supported.
Use surname-first order when a surname can also be a credential, for example
“Do, Aster May”. The search parser returns `None` if either name is missing.
Pass the prepared name and an NPPES row to
`classify_clinician_name(name, row, context=...)`. The row uses
`provider_last_name`, `provider_first_name`, `provider_middle_name`, and the
corresponding optional `provider_other_*` columns. The classifier returns the
strongest permitted rule or `None`. `CLINICIAN_NAME_RULES` exposes the full
strongest-first ordering.

| Evidence established by caller | Context | Rules in priority order |
| --- | --- | --- |
| Common office | `office` | `exact`, `mid_mismatch`, `compound_last`, `relaxed_first`, `surname_typo` |
| Common ZIP | `zip` | `exact`, `compound_last` |
| Other location evidence | `exact` | `exact` |

For a verified office pool, `select_office_clinician(name, candidates, sex=...,
exact_only=...)` returns the candidate row, rule and ambiguity flag. Each
candidate supplies its NPI. Two or more NPIs at the strongest matching tier
produce an ambiguous result unless a supplied sex code uniquely breaks the tie.
The caller selects the eligible pool and any additional candidates eligible for
exact names only. Candidate retrieval, taxonomy eligibility, source identifiers
and cross-office corroboration belong to the invoking workflow.
