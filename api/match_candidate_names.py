"""Look up clinician-name evidence before applying candidate or enrichment limits."""

from itertools import islice

from sqlalchemy import text

from process.clinician_name_matching import CLINICIAN_NAME_RULES, classify_clinician_name

_NAME_PAGE_SIZE = 512


def clinician_name_page_query(prefix, from_sql, npi_column, address_predicates, npi_table):
    """Read distinct locator-eligible NPIs in keyset pages using only the name projection."""
    return text(f"""
        {prefix} named_locations AS (
            SELECT DISTINCT {npi_column} AS npi {from_sql}
             WHERE {" AND ".join(address_predicates)}
               AND {npi_column} > :after_npi
             ORDER BY npi LIMIT :name_page_size
        )
        SELECT n.npi, n.provider_last_name, n.provider_first_name, n.provider_middle_name,
               n.provider_other_last_name, n.provider_other_first_name, n.provider_other_middle_name
          FROM named_locations l JOIN {npi_table} n ON n.npi = l.npi
         ORDER BY n.npi
    """)


def name_rule_priority(rule):
    """Rank evidence in the shared clinician classifier's order."""
    return CLINICIAN_NAME_RULES.index(rule)


async def matching_clinician_npis(params, query, bindings, session, execute):
    """Keep the strongest eligible names, retaining the existing NPI tie order at the internal cap."""
    context = "office" if params.get("address_key") or params.get("address_site_key") else "exact"
    name = params["clinician_name"]
    cap = bindings["candidate_limit"]
    npis_by_rule = {rule: [] for rule in CLINICIAN_NAME_RULES}
    after_npi = 0
    while True:
        page = await execute(query, {**bindings, "after_npi": after_npi, "name_page_size": _NAME_PAGE_SIZE}, session)
        rows = page.mappings().all()
        for row in rows:
            rule = classify_clinician_name(name, row, context=context)
            if rule is not None and len(npis_by_rule[rule]) < cap:
                npis_by_rule[rule].append(row["npi"])
        if len(rows) < _NAME_PAGE_SIZE or len(npis_by_rule["exact"]) == cap:
            break
        after_npi = rows[-1]["npi"]
    ranked_pairs = ((npi, rule) for rule, npis in npis_by_rule.items() for npi in npis)
    return dict(islice(ranked_pairs, cap))
