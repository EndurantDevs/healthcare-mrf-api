# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Strict direct-role graph projection and set extraction, without per-edge JSON."""

from process.network_fhir_typed_contract import ADDRESS_FIELDS, CELL_COLUMNS
from process.provider_directory_humana import API_BASE as _HUMANA_API_BASE
from process.provider_directory_humana import LEGACY_BASE as _HUMANA_LEGACY_BASE

CELL_UNINDEXED_DDL = """resource_type text COLLATE "C" NOT NULL,resource_id text COLLATE "C" NOT NULL,
payload_sha256 text NOT NULL,npi text,active boolean,subject_ref text,network_refs text[] NOT NULL,
location_refs text[] NOT NULL,period_start text,period_end text,location_status text,
first_line text,second_line text,city_name text,state_name text,postal_code text,country_code text,site_id uuid"""
CELL_DDL = CELL_UNINDEXED_DDL + ",\nPRIMARY KEY(resource_type,resource_id)"
ADDRESS_UNINDEXED_DDL = """raw_key text NOT NULL,first_line text,second_line text,city_name text,state_name text,
postal_code text,country_code text,address_key uuid NOT NULL,canonical_identity text NOT NULL"""
ADDRESS_DDL = """raw_key text PRIMARY KEY,first_line text,second_line text,city_name text,state_name text,
postal_code text,country_code text,address_key uuid NOT NULL,canonical_identity text NOT NULL"""
PAIR_UNINDEXED_DDL = """network_source_key text NOT NULL,provider_system text NOT NULL,provider_id text NOT NULL,
location_id uuid NOT NULL,address_key uuid NOT NULL,canonical_identity text NOT NULL,resource_type text NOT NULL,
resource_id text NOT NULL,location_resource_id text NOT NULL,evidence_basis text NOT NULL,reference_rows bigint NOT NULL"""
PAIR_DDL = PAIR_UNINDEXED_DDL + ",\nPRIMARY KEY(resource_type,resource_id,network_source_key,location_resource_id)"

_TEXT_FIELDS = (
    "practitioner_ref",
    "participating_organization_ref",
    "organization_ref",
    "period_start",
    "period_end",
    "status",
    *ADDRESS_FIELDS,
)
_SHAPE = " AND ".join(
    "(p->'%s' IS NULL OR jsonb_typeof(p->'%s') IN ('null','string'))" % (key, key) for key in _TEXT_FIELDS
)
_SHAPE += " AND (p->'active' IS NULL OR jsonb_typeof(p->'active') IN ('null','boolean'))"
_SHAPE += " AND (p->'npi' IS NULL OR jsonb_typeof(p->'npi') IN ('null','string','number'))"
for _key in ("network_refs", "location_refs"):
    _SHAPE += (
        " AND (p->'%s' IS NULL OR p->'%s'='null'::jsonb OR (jsonb_typeof(p->'%s')='array' AND NOT EXISTS(SELECT FROM jsonb_array_elements(CASE WHEN jsonb_typeof(p->'%s')='array' THEN p->'%s' ELSE '[]'::jsonb END) v WHERE jsonb_typeof(v)<>'string')))"
        % ((_key,) * 5)
    )

_ROLE_FIELDS = (
    "npi",
    "active",
    "practitioner_ref",
    "participating_organization_ref",
    "network_refs",
    "location_refs",
    "period_start",
    "period_end",
)

_LUHN_DOUBLE = "(ARRAY[0,2,4,6,8,1,3,5,7,9])"


def _valid_npi_sql(expression, *, escape_braces=False):
    quantifier = "{{9}}" if escape_braces else "{9}"
    return (
        f"CASE WHEN {expression} ~ '^[12][0-9]{quantifier}$' THEN (24"
        + "".join(
            f"+{_LUHN_DOUBLE}[ascii(substr({expression},{pos},1))-47]"
            if pos % 2 == 1
            else f"+(ascii(substr({expression},{pos},1))-48)"
            for pos in range(1, 11)
        )
        + ")%10=0 ELSE false END"
    )


_PRACTITIONER_ROLE_NPI_SQL = (
    """CASE
 WHEN resource_type='PractitionerRole' AND jsonb_typeof(p->'identifiers')='array' THEN (
  SELECT CASE
   WHEN coalesce(bool_or(c.labeled),false) THEN
    (array_agg(c.digits ORDER BY c.role_rank,c.system_rank,c.ordinal) FILTER (WHERE NOT c.is_org))[1]
   ELSE p->>'npi'
  END
  FROM (
   SELECT id_elem.ordinal,
    d.digits,
    (strpos(tc.label_text,'organization')>0 AND strpos(tc.label_text,'practitioner')=0) AS is_org,
    ((strpos(tc.label_text,'organization')>0) <> (strpos(tc.label_text,'practitioner')>0)) AS labeled,
    CASE WHEN strpos(tc.label_text,'practitioner')>0 AND strpos(tc.label_text,'organization')=0 THEN 0 ELSE 1 END AS role_rank,
    CASE WHEN lower(btrim(coalesce(CASE WHEN jsonb_typeof(id_elem.item->'system')='string' THEN id_elem.item->>'system' END,''),E' \\t\\r\\n'))='http://hl7.org/fhir/sid/us-npi' THEN 0 ELSE 1 END AS system_rank
   FROM jsonb_array_elements(p->'identifiers') WITH ORDINALITY AS id_elem(item,ordinal)
   CROSS JOIN LATERAL (
    SELECT regexp_replace(id_elem.item->>'value','[^0-9]','','g') AS digits
   ) d
   CROSS JOIN LATERAL (
    SELECT lower(coalesce(string_agg(part,' '),'')) AS full_text,
           lower(coalesce(string_agg(label_part,' '),'')) AS label_text
    FROM (
     SELECT CASE WHEN jsonb_typeof(id_elem.item->'system')='string' THEN id_elem.item->>'system' END AS part,
            NULL::text AS label_part
     UNION ALL
     SELECT concat_ws(' ',
              CASE WHEN jsonb_typeof(code_item->'system')='string' THEN code_item->>'system' END,
              CASE WHEN jsonb_typeof(code_item->'code')='string' THEN code_item->>'code' END,
              CASE WHEN jsonb_typeof(code_item->'display')='string' THEN code_item->>'display' END,
              CASE WHEN jsonb_typeof(code_item->'text')='string' THEN code_item->>'text' END),
            concat_ws(' ',
              CASE WHEN jsonb_typeof(code_item->'code')='string' THEN code_item->>'code' END,
              CASE WHEN jsonb_typeof(code_item->'display')='string' THEN code_item->>'display' END,
              CASE WHEN jsonb_typeof(code_item->'text')='string' THEN code_item->>'text' END)
     FROM jsonb_array_elements(CASE WHEN jsonb_typeof(id_elem.item->'type_codes')='array' THEN id_elem.item->'type_codes' ELSE '[]'::jsonb END) AS code_item
     WHERE jsonb_typeof(code_item)='object'
    ) parts
   ) tc
   WHERE jsonb_typeof(id_elem.item)='object'
     AND jsonb_typeof(id_elem.item->'value')='string'
     AND (id_elem.item->>'value') ~ '^[ -~]+$'
     AND """
    + _valid_npi_sql("d.digits", escape_braces=True)
    + """
     AND (strpos(tc.full_text,'npi')>0 OR strpos(tc.full_text,'national provider')>0)
  ) c
 )
 ELSE p->>'npi'
END"""
)


def _selected_json(fields):
    return "jsonb_build_object(" + ",".join("'" + key + "',raw->'" + key + "'" for key in fields) + ")"


def _affiliation_projection_clauses(role_fields, use_primary_org_fallback):
    if not use_primary_org_fallback:
        return "", "p->>'participating_organization_ref'"
    return (
        "\n WHEN resource_type='OrganizationAffiliation' THEN " + _selected_json(role_fields + ("organization_ref",)),
        "COALESCE(NULLIF(p->>'participating_organization_ref',''),p->>'organization_ref')",
    )


def _parsed_payload_case(role_fields, affiliation_branch, *, use_role_npi_policy=False):
    role_branch = (
        "\n WHEN resource_type='PractitionerRole' THEN " + _selected_json(role_fields + ("identifiers",))
        if use_role_npi_policy
        else ""
    )
    return (
        "CASE\n WHEN resource_type IN ('Organization','Practitioner') THEN "
        + _selected_json(("npi", "active"))
        + "\n WHEN resource_type='Location' THEN "
        + _selected_json(("status", *ADDRESS_FIELDS))
        + role_branch
        + affiliation_branch
        + "\n ELSE "
        + _selected_json(role_fields)
        + " END p"
    )


def _project_sql(plan_tiers=False, *, use_primary_org_fallback=False, use_role_npi_policy=False):
    """Build the SQL projection template for one typed FHIR cell capture mode."""
    # The plan pass has already validated the selector and stored its deduplicated references.
    plan_references = ",plan.network_refs AS plan_network_refs" if plan_tiers else ""
    plan_join = (
        " LEFT JOIN {plans} plan ON resource_type IN ('OrganizationAffiliation','PractitionerRole') "
        "AND plan.resource_id=split_part(raw->'insurance_plan_refs'->>0,'/',2)"
        if plan_tiers
        else ""
    )
    role_fields = _ROLE_FIELDS + (("network_key_id",) if plan_tiers else ())
    affiliation_branch, affiliation_subject_sql = _affiliation_projection_clauses(role_fields, use_primary_org_fallback)
    npi_sql = _PRACTITIONER_ROLE_NPI_SQL if use_role_npi_policy else "p->>'npi'"
    extra_references = (
        "||ARRAY(SELECT ref FROM jsonb_array_elements_text(coalesce(plan_network_refs,'[]'::jsonb)) ref "
        "WHERE NOT coalesce(nullif(p->'network_refs','null'::jsonb),'[]'::jsonb) ? ref) "
        "||CASE WHEN p->>'network_key_id' IS NULL THEN ARRAY[]::text[] "
        "ELSE ARRAY['UHCPlanTier/'||(p->>'network_key_id')] END"
        if plan_tiers
        else ""
    )
    return (
        """WITH raw_page AS MATERIALIZED (
 SELECT resource_type,resource_id,payload_hash,
 CASE WHEN jsonb_typeof(payload_json)='string' THEN (payload_json #>> '{{}}')::jsonb ELSE payload_json END raw,site_id
 FROM jsonb_to_recordset($1::jsonb) r(resource_type text,resource_id text,payload_hash text,payload_json jsonb,site_id uuid)
 WHERE resource_type=ANY($2::text[])
) , parsed AS MATERIALIZED (
 SELECT resource_type,raw_page.resource_id,payload_hash,site_id"""
        + plan_references
        + ","
        + _parsed_payload_case(role_fields, affiliation_branch, use_role_npi_policy=use_role_npi_policy)
        + " FROM raw_page"
        + plan_join
        + """
) INSERT INTO {cells}("""
        + ",".join(CELL_COLUMNS)
        + """ )
SELECT resource_type,resource_id,payload_hash,"""
        + npi_sql
        + """,(p->>'active')::boolean,
CASE WHEN resource_type='PractitionerRole' THEN p->>'practitioner_ref'
 WHEN resource_type='OrganizationAffiliation' THEN """
        + affiliation_subject_sql
        + """ END,
ARRAY(SELECT jsonb_array_elements_text(coalesce(nullif(p->'network_refs','null'::jsonb),'[]'::jsonb)))"""
        + extra_references
        + """,
ARRAY(SELECT jsonb_array_elements_text(coalesce(nullif(p->'location_refs','null'::jsonb),'[]'::jsonb))),
p->>'period_start',p->>'period_end',p->>'status',"""
        + ",".join("p->>'" + key + "'" for key in ADDRESS_FIELDS)
        + """,site_id
FROM parsed WHERE """
        + _SHAPE
    )


PROJECT_SQL = _project_sql()
PRIMARY_ORG_PROJECT_SQL = _project_sql(use_primary_org_fallback=True)
ROLE_NPI_PROJECT_SQL = _project_sql(use_role_npi_policy=True)
PRIMARY_ORG_ROLE_NPI_PROJECT_SQL = _project_sql(use_primary_org_fallback=True, use_role_npi_policy=True)
PLAN_TIER_PROJECT_SQL = _project_sql(True)

DATE_PATTERN = r"^[0-9]{4}-[0-9]{2}-[0-9]{2}(T[0-9]{2}:[0-9]{2}:[0-9]{2}([.][0-9]+)?(Z|[+-][0-9]{2}:[0-9]{2}))?$"


def _period(column, operator):
    return """CASE WHEN {c} IS NULL THEN true WHEN {c} ~ '{pattern}'
 AND pg_input_is_valid(left({c},10),'date') AND (length({c})=10 OR pg_input_is_valid({c},'timestamptz'))
 THEN left({c},10)::date {op} $2::date ELSE false END""".format(c=column, op=operator, pattern=DATE_PATTERN)


def reference_sql(expression):
    """Render the existing scoped reference expression without changing its SQL semantics."""
    return (
        f"CASE WHEN starts_with({expression},$1::text||'/') THEN substr({expression},length($1::text)+2) "
        f"WHEN $1::text='{_HUMANA_API_BASE}' AND starts_with({expression},'{_HUMANA_LEGACY_BASE}/') "
        f"THEN substr({expression},{len(_HUMANA_LEGACY_BASE) + 2}) ELSE {expression} END"
    )


_NPI = _valid_npi_sql("p.npi")

_ROLE_SCOPE = " AND ".join((_period("r.period_start", "<="), _period("r.period_end", ">=")))
_ROLE_SCOPE += " AND CASE WHEN r.period_start IS NULL OR r.period_end IS NULL THEN true WHEN pg_input_is_valid(left(r.period_start,10),'date') AND pg_input_is_valid(left(r.period_end,10),'date') THEN left(r.period_start,10)::date<=left(r.period_end,10)::date ELSE false END"
_ADDRESS_JOIN = (
    "a.raw_key=encode(sha256(convert_to(jsonb_build_array("
    + ",".join("l." + key for key in ADDRESS_FIELDS)
    + ")::text,'UTF8')),'hex') AND "
    + " AND ".join("l." + key + " IS NOT DISTINCT FROM a." + key for key in ADDRESS_FIELDS)
)


def _reference_predicate(alias, expression, kind):
    reference = reference_sql(expression)
    return (
        alias
        + ".resource_type="
        + kind
        + " AND "
        + alias
        + ".resource_id=split_part("
        + reference
        + ", '/', 2) AND "
        + reference
        + "="
        + alias
        + ".resource_type||'/'||"
        + alias
        + ".resource_id"
    )


_PARENT_KIND = "CASE WHEN r.resource_type='PractitionerRole' THEN 'Practitioner' ELSE 'Organization' END"
_PARENT_LOOKUP = (
    "JOIN LATERAL (SELECT * FROM {cells} p WHERE "
    + _reference_predicate("p", "r.subject_ref", _PARENT_KIND)
    + " OFFSET 0) p ON true"
)
_NETWORK_LOOKUP = (
    "JOIN LATERAL (SELECT net.resource_id FROM {cells} net WHERE "
    + _reference_predicate("net", "raw.ref", "'Organization'")
    + " AND net.active IS DISTINCT FROM false OFFSET 0) net ON true"
)
PAIR_ROLE_PAGE_SIZE = 8192
PAIR_BULK_ROLE_PAGE_SIZE = 65536
SUBJECT_LOOKUP_DDL = (
    'resource_type text COLLATE "C" NOT NULL,resource_id text COLLATE "C" NOT NULL,'
    "npi text NOT NULL,PRIMARY KEY(resource_type,resource_id)"
)
SUBJECT_LOOKUP_INSERT_SQL = (
    "INSERT INTO {subjects}(resource_type,resource_id,npi) "
    "SELECT p.resource_type,p.resource_id,p.npi FROM {cells} p "
    "WHERE p.resource_type IN ('Practitioner','Organization') "
    "AND p.active IS DISTINCT FROM false AND " + _NPI
)
NETWORK_LOOKUP_DDL = 'resource_id text COLLATE "C" PRIMARY KEY'
NETWORK_LOOKUP_INSERT_SQL = (
    "INSERT INTO {networks}(resource_id) "
    "SELECT resource_id FROM {cells} "
    "WHERE resource_type='Organization' AND active IS DISTINCT FROM false"
)
LOCATION_LOOKUP_DDL = (
    'resource_id text COLLATE "C" PRIMARY KEY,site_id uuid,address_key uuid NOT NULL,canonical_identity text NOT NULL'
)
LOCATION_LOOKUP_INSERT_SQL = (
    "INSERT INTO {locations}(resource_id,site_id,address_key,canonical_identity) "
    "SELECT l.resource_id,l.site_id,a.address_key,a.canonical_identity "
    "FROM {cells} l JOIN {addresses} a ON " + _ADDRESS_JOIN + " "
    "WHERE l.resource_type='Location' AND l.location_status IS DISTINCT FROM 'inactive' "
    "AND a.canonical_identity LIKE '%|street'"
)
SUBJECT_STREAM_SQL = (
    "SELECT p.resource_type::text,p.resource_id::text,p.npi::text FROM {cells} p "
    "WHERE p.resource_type IN ('Practitioner','Organization') "
    "AND p.active IS DISTINCT FROM false AND " + _NPI
)
NETWORK_STREAM_SQL = (
    "SELECT resource_id::text FROM {cells} WHERE resource_type='Organization' AND active IS DISTINCT FROM false"
)
LOCATION_STREAM_SQL = (
    "SELECT l.resource_id::text,l.site_id::uuid,a.address_key::uuid,a.canonical_identity::text "
    "FROM {cells} l JOIN {addresses} a ON " + _ADDRESS_JOIN + " "
    "WHERE l.resource_type='Location' AND l.location_status IS DISTINCT FROM 'inactive' "
    "AND a.canonical_identity LIKE '%|street'"
)
ROLE_STREAM_SQL = (
    "SELECT r.resource_type::text,r.resource_id::text,r.npi::text,r.subject_ref::text,"
    "r.network_refs::text[],r.location_refs::text[] "
    "FROM {cells} r "
    "WHERE r.resource_type=$1::text AND r.resource_id>$3::text AND r.resource_id<=$4::text "
    "AND r.active IS DISTINCT FROM false "
    "AND r.subject_ref IS NOT NULL "
    "AND cardinality(r.network_refs)>0 "
    "AND cardinality(r.location_refs)>0 "
    "AND " + _ROLE_SCOPE + ' ORDER BY r.resource_id COLLATE "C"'
)


def _producer_role_cte_sql():
    """Render bounded role-page and subject-match CTEs for producer pair extraction."""
    subject_ref_expr = reference_sql("r.subject_ref")
    return (
        """WITH role_page AS MATERIALIZED (
 SELECT r.resource_type,r.resource_id,r.npi,r.network_refs,r.location_refs,
 ("""
        + _PARENT_KIND
        + """) COLLATE "C" AS subject_kind,
 split_part("""
        + subject_ref_expr
        + """, '/', 2) COLLATE "C" AS subject_id,
 """
        + subject_ref_expr
        + """ AS normalized_subject_ref
 FROM {cells} r
 WHERE r.resource_type IN ('PractitionerRole','OrganizationAffiliation')
 AND r.resource_type=$3::text AND r.resource_type=$5::text
 AND r.resource_id>$4::text AND r.resource_id<=$6::text
 AND r.active IS DISTINCT FROM false
 AND r.subject_ref IS NOT NULL
 AND cardinality(r.network_refs)>0
 AND cardinality(r.location_refs)>0
 AND """
        + _ROLE_SCOPE
        + """
), matched_roles AS MATERIALIZED (
 SELECT r.resource_type,r.resource_id,p.npi,r.network_refs,r.location_refs
 FROM role_page r
 JOIN {subjects} p ON p.resource_type=r.subject_kind AND p.resource_id=r.subject_id
 AND r.normalized_subject_ref=p.resource_type||'/'||p.resource_id
 WHERE r.npi IS NULL OR r.npi=p.npi
)
"""
    )


def _producer_pair_sql(*, plan_tiers=False):
    """Build set-based role-to-office pair SQL joining pre-materialized subject, network, and location lookups."""
    raw_ref_expr = reference_sql("raw.ref")
    org_filter = " WHERE NOT (raw.ref ~ '^UHCPlanTier/[0-9a-f]{64}$')" if plan_tiers else ""
    network_union = (
        " UNION ALL SELECT raw.ref,count(*)::bigint AS multiplicity"
        " FROM unnest(mr.network_refs) raw(ref)"
        " WHERE raw.ref ~ '^UHCPlanTier/[0-9a-f]{64}$' GROUP BY 1"
        if plan_tiers
        else ""
    )
    return (
        _producer_role_cte_sql()
        + """SELECT nr.resource_id,'npi'::text,mr.npi,lr.site_id,lr.address_key,lr.canonical_identity,
mr.resource_type,mr.resource_id,lr.resource_id,
CASE WHEN mr.resource_type='OrganizationAffiliation' THEN 'affiliation_network_participant_location'
 ELSE 'role_network_direct_location' END,nr.multiplicity*lr.multiplicity
FROM matched_roles mr
JOIN LATERAL (
 SELECT matched_net.resource_id,sum(matched_net.multiplicity)::bigint AS multiplicity
 FROM (
  SELECT net.resource_id,org_refs.multiplicity
  FROM (
   SELECT """
        + raw_ref_expr
        + """ COLLATE "C" AS ref,count(*)::bigint AS multiplicity
   FROM unnest(mr.network_refs) raw(ref)"""
        + org_filter
        + """ GROUP BY 1
  ) org_refs
  JOIN {networks} net ON net.resource_id=split_part(org_refs.ref,'/',2)
  AND org_refs.ref='Organization/'||net.resource_id"""
        + network_union
        + """
 ) matched_net
 GROUP BY matched_net.resource_id
) nr ON true
JOIN LATERAL (
 SELECT l.resource_id,l.site_id,l.address_key,l.canonical_identity,loc_refs.multiplicity
 FROM (
  SELECT """
        + raw_ref_expr
        + """ COLLATE "C" AS ref,count(*)::bigint AS multiplicity
  FROM unnest(mr.location_refs) raw(ref) GROUP BY 1
 ) loc_refs
 JOIN {locations} l ON l.resource_id=split_part(loc_refs.ref,'/',2)
 AND loc_refs.ref='Location/'||l.resource_id
) lr ON true"""
    )


PRODUCER_PAIR_SQL = _producer_pair_sql()
PRODUCER_PLAN_TIER_PAIR_SQL = _producer_pair_sql(plan_tiers=True)


def _role_page_sql(first_parameter, limit=128):
    """Bound the driving relation before planning the reference joins."""
    return f"""WITH role_page AS MATERIALIZED (
 SELECT * FROM {{cells}}
 WHERE resource_type IN ('PractitionerRole','OrganizationAffiliation')
 AND resource_type=${first_parameter}::text AND resource_type=${first_parameter + 2}::text
 AND resource_id>${first_parameter + 1}::text AND resource_id<=${first_parameter + 3}::text
 ORDER BY resource_id LIMIT {limit}
)
"""


PAIR_SQL = (
    _role_page_sql(3, PAIR_ROLE_PAGE_SIZE)
    + """SELECT nr.resource_id,'npi'::text,p.npi,l.site_id,a.address_key,a.canonical_identity,
r.resource_type,r.resource_id,l.resource_id,
CASE WHEN r.resource_type='OrganizationAffiliation' THEN 'affiliation_network_participant_location'
 ELSE 'role_network_direct_location' END,nr.multiplicity*lr.multiplicity
FROM role_page r """
    + _PARENT_LOOKUP
    + """
JOIN LATERAL (SELECT net.resource_id,count(*)::bigint multiplicity FROM unnest(r.network_refs) raw(ref)
 """
    + _NETWORK_LOOKUP
    + """ GROUP BY net.resource_id) nr ON true
JOIN LATERAL (SELECT """
    + reference_sql("raw.ref")
    + """ COLLATE "C" AS ref,count(*)::bigint multiplicity FROM unnest(r.location_refs) raw(ref) GROUP BY 1) lr ON true
JOIN LATERAL (SELECT * FROM {cells} l WHERE l.resource_type='Location' AND l.resource_id=split_part(lr.ref,'/',2)
 AND lr.ref=l.resource_type||'/'||l.resource_id AND l.location_status IS DISTINCT FROM 'inactive' OFFSET 0) l ON true
JOIN LATERAL (SELECT * FROM {addresses} a WHERE """
    + _ADDRESS_JOIN
    + """ OFFSET 0) a ON true
WHERE r.resource_type IN ('PractitionerRole','OrganizationAffiliation') AND r.active IS DISTINCT FROM false
AND (r.resource_type,r.resource_id)>($3::text,$4::text) AND (r.resource_type,r.resource_id)<=($5::text,$6::text)
AND p.active IS DISTINCT FROM false AND (r.npi IS NULL OR r.npi=p.npi)
AND """
    + _NPI
    + " AND "
    + _ROLE_SCOPE
    + " AND a.canonical_identity LIKE '%|street'"
)

# The raw checker independently normalizes typed reference arrays and eligibility in
# Python. Its SQL joins those validated reference targets without producer predicates.
CHECKER_DDL = """resource_type text COLLATE "C" NOT NULL,resource_id text COLLATE "C" NOT NULL,subject_kind text NOT NULL,subject_id text,
network_ids text[] NOT NULL,location_ids text[] NOT NULL,eligible boolean NOT NULL,valid_npi boolean NOT NULL,
PRIMARY KEY(resource_type,resource_id)"""
CHECKER_PAIR_SQL = (
    _role_page_sql(1, PAIR_ROLE_PAGE_SIZE)
    + """SELECT net.resource_id,'npi'::text,p.npi,l.site_id,a.address_key,a.canonical_identity,
r.resource_type,r.resource_id,l.resource_id,
CASE WHEN r.resource_type='OrganizationAffiliation' THEN 'affiliation_network_participant_location'
 ELSE 'role_network_direct_location' END,ni.multiplicity*li.multiplicity
FROM role_page r JOIN LATERAL (SELECT * FROM {checks} x WHERE (x.resource_type,x.resource_id)=(r.resource_type,r.resource_id) OFFSET 0) x ON true
JOIN LATERAL (SELECT * FROM {cells} p WHERE p.resource_type=x.subject_kind AND p.resource_id=x.subject_id OFFSET 0) p ON true
JOIN LATERAL (SELECT * FROM {checks} px WHERE (px.resource_type,px.resource_id)=(p.resource_type,p.resource_id) OFFSET 0) px ON true
CROSS JOIN LATERAL (SELECT id,count(*)::bigint multiplicity FROM unnest(x.location_ids) id GROUP BY id) li
JOIN LATERAL (SELECT * FROM {cells} l WHERE l.resource_type='Location' AND l.resource_id=li.id OFFSET 0) l ON true
JOIN LATERAL (SELECT * FROM {checks} lx WHERE (lx.resource_type,lx.resource_id)=(l.resource_type,l.resource_id) OFFSET 0) lx ON true
CROSS JOIN LATERAL (SELECT id,count(*)::bigint multiplicity FROM unnest(x.network_ids) id GROUP BY id) ni
JOIN LATERAL (SELECT * FROM {cells} net WHERE net.resource_type='Organization' AND net.resource_id=ni.id OFFSET 0) net ON true
JOIN LATERAL (SELECT * FROM {checks} nx WHERE (nx.resource_type,nx.resource_id)=(net.resource_type,net.resource_id) OFFSET 0) nx ON true
JOIN LATERAL (SELECT * FROM {addresses} a WHERE """
    + _ADDRESS_JOIN
    + """ OFFSET 0) a ON true
WHERE r.resource_type IN ('PractitionerRole','OrganizationAffiliation') AND x.eligible AND px.eligible
AND (r.resource_type,r.resource_id)>($1::text,$2::text) AND (r.resource_type,r.resource_id)<=($3::text,$4::text)
AND lx.eligible AND nx.eligible AND px.valid_npi AND (r.npi IS NULL OR p.npi=r.npi)
AND a.canonical_identity LIKE '%|street'"""
)

PROVIDER_ONLY_PAGE_SIZE = 16384
PROVIDER_ONLY_SQL = (
    _role_page_sql(3, PROVIDER_ONLY_PAGE_SIZE)
    + """SELECT nr.resource_id AS network_source_key,p.npi AS provider_id,r.resource_type,r.resource_id
FROM role_page r """
    + _PARENT_LOOKUP
    + """
JOIN LATERAL (SELECT DISTINCT net.resource_id FROM unnest(r.network_refs) raw(ref)
 """
    + _NETWORK_LOOKUP
    + """ ) nr ON true
WHERE r.resource_type IN ('PractitionerRole','OrganizationAffiliation') AND r.active IS DISTINCT FROM false
AND (r.resource_type,r.resource_id)>($3::text,$4::text) AND (r.resource_type,r.resource_id)<=($5::text,$6::text)
AND p.active IS DISTINCT FROM false AND (r.npi IS NULL OR r.npi=p.npi) AND cardinality(r.location_refs)=0
AND """
    + _NPI
    + " AND "
    + _ROLE_SCOPE
)


def _plan_tier_networks(query):
    if query.count(_NETWORK_LOOKUP) != 1:
        raise ValueError("registry_fhir_typed_network_template_invalid")
    extended = _NETWORK_LOOKUP.replace(
        " OFFSET 0) net ON true",
        " UNION ALL SELECT raw.ref WHERE raw.ref ~ '^UHCPlanTier/[0-9a-f]{64}$' OFFSET 0) net ON true",
    )
    return query.replace(_NETWORK_LOOKUP, extended)


PLAN_TIER_PAIR_SQL = _plan_tier_networks(PAIR_SQL)
PLAN_TIER_PROVIDER_ONLY_SQL = _plan_tier_networks(PROVIDER_ONLY_SQL)


def _set_provider_only_sql(*, plan_tiers=False):
    """Build single-pass set-based SQL for provider-only roles, filtering empty locations first."""
    subject_ref_expr = reference_sql("r.subject_ref")
    raw_ref_expr = reference_sql("raw.ref")
    plan_tier_arm = (
        "\nUNION\n"
        "SELECT en.raw_ref AS network_source_key,en.provider_id,en.resource_type,en.resource_id\n"
        "FROM expanded_networks en\n"
        "WHERE en.raw_ref ~ '^UHCPlanTier/[0-9a-f]{64}$'"
        if plan_tiers
        else ""
    )
    return (
        "WITH provider_only_roles AS MATERIALIZED (\n"
        " SELECT r.resource_type,r.resource_id,r.npi,r.network_refs,\n"
        " (" + _PARENT_KIND + ') COLLATE "C" AS subject_kind,\n'
        " split_part(" + subject_ref_expr + ", '/', 2) COLLATE \"C\" AS subject_id,\n"
        " " + subject_ref_expr + " AS normalized_subject_ref\n"
        " FROM {cells} r\n"
        " WHERE r.resource_type IN ('PractitionerRole','OrganizationAffiliation')\n"
        " AND r.active IS DISTINCT FROM false\n"
        " AND r.subject_ref IS NOT NULL\n"
        " AND cardinality(r.location_refs)=0\n"
        " AND cardinality(r.network_refs)>0\n"
        " AND " + _ROLE_SCOPE + "\n),\n"
        "matched_subjects AS MATERIALIZED (\n"
        " SELECT r.resource_type,r.resource_id,p.npi AS provider_id,r.network_refs\n"
        " FROM provider_only_roles r\n"
        " JOIN {cells} p ON p.resource_type=r.subject_kind AND p.resource_id=r.subject_id\n"
        " AND r.normalized_subject_ref=p.resource_type||'/'||p.resource_id\n"
        " WHERE p.active IS DISTINCT FROM false AND (r.npi IS NULL OR r.npi=p.npi) AND " + _NPI + "\n),\n"
        "expanded_networks AS (\n"
        " SELECT DISTINCT ms.resource_type,ms.resource_id,ms.provider_id,\n"
        " " + raw_ref_expr + ' COLLATE "C" AS normalized_ref,raw.ref AS raw_ref\n'
        " FROM matched_subjects ms\n"
        " CROSS JOIN LATERAL unnest(ms.network_refs) raw(ref)\n"
        "),\n"
        "active_networks AS (\n"
        " SELECT resource_id FROM {cells}\n"
        " WHERE resource_type='Organization' AND active IS DISTINCT FROM false\n"
        ")\n"
        "SELECT DISTINCT net.resource_id AS network_source_key,en.provider_id,en.resource_type,en.resource_id\n"
        "FROM expanded_networks en\n"
        "JOIN active_networks net ON net.resource_id=split_part(en.normalized_ref,'/',2)\n"
        " AND en.normalized_ref='Organization/'||net.resource_id" + plan_tier_arm
    )


SET_PROVIDER_ONLY_SQL = _set_provider_only_sql()
PLAN_TIER_SET_PROVIDER_ONLY_SQL = _set_provider_only_sql(plan_tiers=True)

_CHECKER_NETWORK = """JOIN LATERAL (SELECT * FROM {cells} net WHERE net.resource_type='Organization' AND net.resource_id=ni.id OFFSET 0) net ON true
JOIN LATERAL (SELECT * FROM {checks} nx WHERE (nx.resource_type,nx.resource_id)=(net.resource_type,net.resource_id) OFFSET 0) nx ON true"""
_CHECKER_PLAN_TIER_NETWORK = """JOIN LATERAL (
 SELECT ni.id AS resource_id WHERE ni.id ~ '^UHCPlanTier/[0-9a-f]{64}$'
 UNION ALL SELECT net.resource_id FROM {cells} net JOIN {checks} nx
 ON (nx.resource_type,nx.resource_id)=(net.resource_type,net.resource_id)
 WHERE net.resource_type='Organization' AND net.resource_id=ni.id AND nx.eligible OFFSET 0
) net ON true"""
if CHECKER_PAIR_SQL.count(_CHECKER_NETWORK) != 1 or CHECKER_PAIR_SQL.count("AND nx.eligible") != 1:
    raise ValueError("registry_fhir_typed_network_template_invalid")
PLAN_TIER_CHECKER_PAIR_SQL = CHECKER_PAIR_SQL.replace("AND nx.eligible", "").replace(
    _CHECKER_NETWORK, _CHECKER_PLAN_TIER_NETWORK
)
