# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Final bounded batch validation after metadata candidate writers close."""

import hashlib
import json
import re
from datetime import date, datetime, timezone

import asyncpg

from db.plan_release_storage import storage_identifier
from process.network_approved_source_bindings import RegistryNetworkSourceCoordinates
from process.provider_directory_humana import SOURCE_ID as HUMANA_SOURCE_ID
from process.registry_fhir_catalog_extraction import (
    fhir_source_uri,
)
from process.registry_fhir_catalog_fingerprints import approved_fhir_catalog_fingerprints
from process.registry_fhir_catalog_network_policy import SUPPORTED_NETWORK_HYGIENE_POLICIES
from process.registry_fhir_catalog_source_companies import validate_fhir_catalog_source_companies
from process.registry_fhir_catalog_sources import (
    is_delta_positive_catalog_descriptor,
    validate_fhir_catalog_source_descriptor,
)
from process.registry_fhir_catalog_validation_parallel import (
    current_catalog_validation_pool_factory,
    run_parallel_catalog_validation,
)
from process.registry_fhir_plan_tier import (
    EQUIVALENT_REFERENCE_BASE_TRANSFORM,
    SUPPORTED_TRANSFORMS,
    TRANSFORM_VERSION,
)
from process.registry_network_catalog_read import (
    catalog_text,
)
from process.uhc_provider_file_source_identity import UHC_PROVIDER_FILE_SOURCE_ID

INPUT_FIELDS = (
    "network_generation",
    "manifest_sha256",
    "metadata_approved_revision",
    "membership_mapping_sha256",
    "mapping_sha256",
    "standing_grant_sha256",
    "source_vector_json",
    "projector_version",
    "as_of",
)
PAGE_ROWS = 1000
PAGE_BYTES = 34 * 1024 * 1024
_TABLES = (
    "registry_fhir_catalog_binding",
    "registry_fhir_catalog_network",
    "registry_fhir_catalog_observation",
    "registry_fhir_catalog_relationship",
    "registry_fhir_catalog_source",
)
_SOURCE_COORDINATES = {"source_system", "source_id", "dataset_schema", "dataset_id", "producer_id", "edition_id"}


def _invalid(reason="validation_failed"):
    raise ValueError("registry_fhir_catalog_" + reason)


def canonical_json(document):
    """Encode semantic metadata consistently for input and content fingerprints."""
    return json.dumps(document, sort_keys=True, ensure_ascii=False, separators=(",", ":"), allow_nan=False)


def _digest(encoded):
    if type(encoded) is not str or re.fullmatch(r"[0-9a-f]{64}", encoded) is None:
        _invalid("inputs_invalid")


def _is_allowed_extraction_transform(entry):
    transform = entry["extraction_transform"]
    if transform == TRANSFORM_VERSION:
        return entry["source_id"] == UHC_PROVIDER_FILE_SOURCE_ID
    if transform == EQUIVALENT_REFERENCE_BASE_TRANSFORM:
        return entry["source_id"] == HUMANA_SOURCE_ID
    return False


def validate_fhir_catalog_source_vector(vector):
    """Validate the complete ordered source vector before selecting active inputs."""
    if type(vector) is not list or len(canonical_json(vector).encode()) > PAGE_BYTES:
        _invalid("inputs_invalid")
    previous, seen = None, set()
    for entry in vector:
        fields = {"source_generation", "source_id", "status"}
        optional_fields = {"extraction_transform", "network_hygiene", "source_companies"}
        if type(entry) is not dict or not fields <= set(entry) <= fields | optional_fields:
            _invalid("inputs_invalid")
        if "extraction_transform" in entry and not _is_allowed_extraction_transform(entry):
            _invalid("inputs_invalid")
        if "network_hygiene" in entry and entry["network_hygiene"] not in SUPPORTED_NETWORK_HYGIENE_POLICIES:
            _invalid("inputs_invalid")
        if "source_companies" in entry:
            validate_fhir_catalog_source_companies(entry["source_companies"])
        _digest(entry["source_generation"])
        catalog_text(entry["source_id"], 128)
        key = (entry["source_id"], entry["source_generation"])
        if entry["status"] not in {"current", "last_good"} or entry["source_id"] == "registry-manual":
            _invalid("inputs_invalid")
        if entry["source_generation"] in seen or previous is not None and key <= previous:
            _invalid("inputs_invalid")
        seen.add(entry["source_generation"])
        previous = key


def snapshot_inputs(snapshot):
    """Normalize serialized pins without including physical or publication state."""
    inputs_by_field = {field: snapshot[field] for field in INPUT_FIELDS}
    if type(inputs_by_field["source_vector_json"]) is str:
        inputs_by_field["source_vector_json"] = json.loads(inputs_by_field["source_vector_json"])
    if type(inputs_by_field["as_of"]) is date:
        inputs_by_field["as_of"] = inputs_by_field["as_of"].isoformat()
    if inputs_by_field["projector_version"] not in SUPPORTED_TRANSFORMS:
        _invalid("projector_invalid")
    for field in ("membership_mapping_sha256", "mapping_sha256", "standing_grant_sha256"):
        _digest(inputs_by_field[field])
    if (inputs_by_field["network_generation"] is None) != (inputs_by_field["manifest_sha256"] is None):
        _invalid("inputs_invalid")
    if inputs_by_field["network_generation"] is not None:
        _digest(inputs_by_field["manifest_sha256"])
        if (
            type(inputs_by_field["network_generation"]) is not int
            or not 0 < inputs_by_field["network_generation"] < 2**63
        ):
            _invalid("inputs_invalid")
    validate_fhir_catalog_source_vector(inputs_by_field["source_vector_json"])
    if inputs_by_field["projector_version"] != TRANSFORM_VERSION and any(
        "extraction_transform" in entry for entry in inputs_by_field["source_vector_json"]
    ):
        _invalid("inputs_invalid")
    for field, minimum in (("metadata_approved_revision", 0),):
        if type(inputs_by_field[field]) is not int or not minimum <= inputs_by_field[field] < 2**63:
            _invalid("inputs_invalid")
    as_of = inputs_by_field["as_of"]
    if type(as_of) is not str or date.fromisoformat(as_of).isoformat() != as_of:
        _invalid("inputs_invalid")
    accounting = snapshot.get("accounting_json") or {}
    accounting = json.loads(accounting) if type(accounting) is str else accounting
    native_inputs = snapshot.get("imported_source_inventory", accounting.get("imported_source_inventory"))
    if native_inputs is not None:
        if (
            type(native_inputs) is not dict
            or set(native_inputs) != {"contract", "token", "native_sources"}
            or native_inputs["contract"] != "registry-imported-catalog-inputs-v1"
            or type(native_inputs["native_sources"]) is not list
            or len(native_inputs["native_sources"]) > 1000
        ):
            _invalid("inputs_invalid")
        _digest(native_inputs["token"])
        inputs_by_field["imported_source_inventory"] = native_inputs
    return inputs_by_field


def has_imported_source_inventory(snapshot) -> bool:
    """Return True when a snapshot carries or declares imported_source_inventory."""
    accounting = snapshot["accounting_json"] if "accounting_json" in snapshot else None
    if type(accounting) is str:
        try:
            accounting = json.loads(accounting)
        except ValueError:
            return True
    if accounting is not None and (type(accounting) is not dict or "imported_source_inventory" in accounting):
        return True
    custody = snapshot["custody_json"] if "custody_json" in snapshot else None
    if type(custody) is str:
        try:
            custody = json.loads(custody)
        except ValueError:
            return True
    if custody is not None:
        if type(custody) is not dict:
            return True
        validation = custody.get("validation", custody)
        if type(validation) is dict:
            inputs = validation.get("inputs")
            if type(inputs) is dict and "imported_source_inventory" in inputs:
                return True
    return False


def metadata_generation(snapshot):
    """Hash semantic pins independently of the metadata candidate location."""
    inputs = snapshot_inputs(snapshot)
    native_inputs = inputs.get("imported_source_inventory")
    if native_inputs is not None:
        # Membership points back to this cohort; association fields cannot also define its content hash.
        inputs.update(network_generation=None, manifest_sha256=None)
    return hashlib.sha256(canonical_json(inputs).encode()).hexdigest()


def _source_descriptor(document):
    """Dispatch only explicit native descriptors; historical FHIR records keep their existing validator."""
    from process.registry_native_network_catalog import is_native_catalog_source, validate_native_catalog_descriptor

    if is_native_catalog_source(document):
        return validate_native_catalog_descriptor(document)["coordinates"]
    return _fhir_source_descriptor(document)


def _fhir_source_descriptor(document):
    """Validate the supported historical or named FHIR source data shape."""
    required_fields = {
        "coordinates",
        "profile",
        "endpoint_id",
        "dataset_sha256",
        "source_uri",
        "accepted_receipt_id",
        "accepted_receipt_sha256",
        "complete",
        "previous_dataset_id",
    }
    # Descriptors carried from before named publication record a resource heap number instead of table names;
    # their content stays bound by the source generation digest over the stored document.
    if (
        type(document) is not dict
        or not required_fields <= document.keys()
        or ("tables" in document) == ("resource_table_oid" in document)
    ):
        _invalid("source_invalid")
    coordinates = document["coordinates"]
    if type(coordinates) is not dict or set(coordinates) != _SOURCE_COORDINATES:
        _invalid("source_invalid")
    RegistryNetworkSourceCoordinates(**coordinates)
    if coordinates["source_system"] != "fhir" or coordinates["source_id"] == "registry-manual":
        _invalid("source_invalid")
    if (
        document["profile"] not in {"raw_fhir", "published_normalized", "retained_normalized"}
        or type(document["complete"]) is not bool
    ):
        _invalid("source_invalid")
    if (document["profile"] == "retained_normalized") != (
        coordinates["producer_id"] == "registry-retained-normalized-fhir-v1"
    ):
        _invalid("source_invalid")
    for field, maximum in (("endpoint_id", 64), ("accepted_receipt_id", 128)):
        catalog_text(document[field], maximum)
    for field in ("dataset_sha256", "accepted_receipt_sha256"):
        _digest(document[field])
    if document["previous_dataset_id"] is not None:
        catalog_text(document["previous_dataset_id"], 128)
    tables = document.get("tables", {})
    if "tables" in document and (type(tables) is not dict or set(tables) != {"header", "resource"}):
        _invalid("source_invalid")
    for relation in tables.values():
        if type(relation) is not dict or set(relation) != {"schema", "name"}:
            _invalid("source_invalid")
        storage_identifier(relation["schema"])
        storage_identifier(relation["name"])
    if document["source_uri"] is None:
        if document["profile"] != "retained_normalized":
            _invalid("source_invalid")
    else:
        catalog_text(document["source_uri"], 2048)
        fhir_source_uri(document["source_uri"])
    if document["profile"] == "retained_normalized":
        _digest(document.get("capture_sha256"))
    return coordinates


def _source_document(row):
    descriptor = row["descriptor_json"]
    coordinates = _source_descriptor(descriptor)
    if row["source_id"] != coordinates["source_id"] or row["profile"] != descriptor["profile"]:
        _invalid("source_invalid")
    for field in ("accepted_at", "created_at"):
        timestamp = datetime.fromisoformat(row[field])
        if timestamp.utcoffset() is None:
            _invalid("source_invalid")
        row[field] = timestamp.astimezone(timezone.utc).isoformat()


_SOURCE_BINDINGS_CTE = """WITH vector AS MATERIALIZED (
 SELECT * FROM jsonb_to_recordset($3::jsonb) AS selected(source_generation text,source_id text,status text)
), binding_source_matches AS MATERIALIZED (
 SELECT metadata_generation,binding_id,
   min(source_generation) AS matched_generation,
   count(*) AS source_matches
 FROM (
   SELECT b.metadata_generation,b.binding_id,s.source_generation
   FROM {namespace}.registry_fhir_catalog_binding b
   JOIN {namespace}.registry_fhir_catalog_source s
     ON s.source_generation=left(b.document_json->>'evidence_id',64)
    AND b.document_json->>'evidence_id'=s.source_generation||':Organization/'||(b.document_json->>'source_key')
   UNION
   SELECT b.metadata_generation,b.binding_id,s.source_generation
   FROM {namespace}.registry_fhir_catalog_binding b
   JOIN {namespace}.registry_fhir_catalog_source s
     ON s.source_generation=b.document_json->'source_scope'->>'source_generation'
    AND ((s.descriptor_json->>'contract'='registry-native-network-source-v1'
      AND b.document_json->>'producer_id'='registry-native-network-source-v1')
      OR (b.document_json->'source_scope'->>'kind'='uhc_plan_tier_v1' AND s.profile='published_normalized'))
   UNION
   SELECT b.metadata_generation,b.binding_id,s.source_generation
   FROM {namespace}.registry_fhir_catalog_binding b
   JOIN {namespace}.registry_fhir_catalog_source s
     ON b.document_json->'source_scope' ? 'insurance_plan_id'
    AND s.profile='retained_normalized'
    AND s.descriptor_json->>'capture_sha256'=b.document_json->'source_scope'->>'capture_sha256'
    AND b.document_json->>'source_system' IS NOT DISTINCT FROM s.descriptor_json->'coordinates'->>'source_system'
    AND b.document_json->>'source_id' IS NOT DISTINCT FROM s.descriptor_json->'coordinates'->>'source_id'
    AND b.document_json->>'dataset_schema' IS NOT DISTINCT FROM s.descriptor_json->'coordinates'->>'dataset_schema'
    AND b.document_json->>'dataset_id' IS NOT DISTINCT FROM s.descriptor_json->'coordinates'->>'dataset_id'
    AND b.document_json->>'producer_id' IS NOT DISTINCT FROM s.descriptor_json->'coordinates'->>'producer_id'
    AND b.document_json->>'edition_id' IS NOT DISTINCT FROM s.descriptor_json->'coordinates'->>'edition_id'
 ) matches
 GROUP BY metadata_generation,binding_id
), source_bindings AS NOT MATERIALIZED (
 SELECT b.*,m.matched_generation,s.accepted_at,v.status AS source_status,
   s.descriptor_json->'coordinates' AS source_coordinates,
   s.descriptor_json->>'profile' AS source_profile,s.descriptor_json->'complete' AS source_complete,
   coalesce(s.descriptor_json->>'contract'='registry-native-network-source-v1',false) AS is_native,
   b.document_json->'source_scope' ? 'insurance_plan_id' AS is_product,
   coalesce(b.document_json->'source_scope'->>'kind'='uhc_plan_tier_v1',false) AS is_tier,
   coalesce(m.source_matches,0) AS source_matches,
   coalesce(({carried_binding_expr}),false) AS is_carried_prior
 FROM {namespace}.registry_fhir_catalog_binding b
 LEFT JOIN binding_source_matches m USING(metadata_generation,binding_id)
 LEFT JOIN {namespace}.registry_fhir_catalog_source s ON s.source_generation=m.matched_generation
 LEFT JOIN vector v ON v.source_generation=m.matched_generation
)"""

_NETWORKS_SQL = """SELECT count(*)>0 AS invalid
 FROM {namespace}.registry_fhir_catalog_network n
 LEFT JOIN {control}.network_registry_identity i USING(network_id)
 LEFT JOIN {control}.registry_approved_record a ON a.approved_revision=$2 AND a.record_kind='network' AND a.record_key=n.network_id::text
 WHERE i.network_id IS NULL OR n.metadata_generation<>$1
   OR (a.record_json->>'archived' IS NOT NULL AND NOT pg_input_is_valid(a.record_json->>'archived','boolean'))
   OR n.archived IS DISTINCT FROM coalesce(
     CASE WHEN pg_input_is_valid(a.record_json->>'archived','boolean')
       THEN (a.record_json->>'archived')::boolean END,false)"""

_SOURCES_SQL = """WITH vector AS MATERIALIZED (
 SELECT * FROM jsonb_to_recordset($1::jsonb) AS selected(source_generation text,source_id text,status text)
)
SELECT ((SELECT count(*)>0 FROM {namespace}.registry_fhir_catalog_source s
 LEFT JOIN vector v USING(source_generation)
 WHERE s.source_id IS DISTINCT FROM v.source_id OR v.source_generation IS NULL
   OR (v.status='current' AND s.descriptor_json->'complete'<>'true'::jsonb
     AND NOT(s.source_generation=ANY($2::text[]))))
OR (SELECT count(*)>0 FROM vector v LEFT JOIN {namespace}.registry_fhir_catalog_source s USING(source_generation)
 WHERE s.source_generation IS NULL)) AS invalid"""

# Order both aggregates along the primary key prefix (source_generation, resource_type, resource_id)
# so PostgreSQL streams GroupAggregate over Index Only Scan without hash-table temp spills.
_OBSERVATION_TOTALS_SQL = """WITH resources AS (
 SELECT source_generation,resource_type,resource_id,count(*) AS observations
 FROM {namespace}.registry_fhir_catalog_observation
 GROUP BY source_generation,resource_type,resource_id
 ORDER BY source_generation,resource_type,resource_id
), totals AS (
 SELECT source_generation,sum(observations) AS observations,count(*) AS resources
 FROM resources
 GROUP BY source_generation
 ORDER BY source_generation
)
SELECT count(*)>0 AS invalid FROM {namespace}.registry_fhir_catalog_source s FULL JOIN totals t USING(source_generation)
 WHERE s.source_generation IS NULL OR coalesce(t.observations,0)<>s.observation_rows
    OR coalesce(t.resources,0)>s.source_rows"""

_OBSERVATION_TOTALS_AND_ACCOUNTING_SQL = """WITH resources AS (
 SELECT o.source_generation,o.resource_type,o.resource_id,
   count(*)::bigint AS observations,
   sum(pg_column_size(o))::bigint AS resource_bytes
 FROM {namespace}.registry_fhir_catalog_observation AS o
 GROUP BY o.source_generation,o.resource_type,o.resource_id
), totals AS (
 SELECT source_generation,
   sum(observations)::bigint AS observations,
   count(*)::bigint AS resources,
   sum(resource_bytes)::bigint AS gen_bytes
 FROM resources
 GROUP BY source_generation
)
SELECT
 coalesce(bool_or(
   s.source_generation IS NULL
   OR coalesce(t.observations,0)<>s.observation_rows
   OR coalesce(t.resources,0)>s.source_rows
 ),false) AS invalid,
 coalesce(sum(t.observations),0)::bigint AS rows,
 coalesce(sum(t.gen_bytes),0)::bigint AS bytes
FROM {namespace}.registry_fhir_catalog_source s FULL JOIN totals t USING(source_generation)"""

_BINDINGS_SQL = (
    _SOURCE_BINDINGS_CTE
    + """
SELECT count(*)>0 AS invalid FROM source_bindings b
 LEFT JOIN {namespace}.registry_fhir_catalog_network n USING(metadata_generation,network_id)
 LEFT JOIN LATERAL (
   SELECT o.document_json FROM {namespace}.registry_fhir_catalog_observation o
   WHERE NOT b.is_carried_prior AND NOT b.is_product AND NOT b.is_tier AND NOT b.is_native AND o.source_generation=b.matched_generation
     AND o.resource_type='Organization' AND o.resource_id=b.document_json->>'source_key' AND o.observation_kind='organization'
   -- Keep this lookup keyed to the binding rather than joining all organization observations.
   OFFSET 0
 ) o ON true
 LEFT JOIN {control}.registry_approved_record product ON b.is_product
   AND product.approved_revision=$2 AND product.record_kind='network_binding' AND product.record_key=b.binding_id::text
 WHERE n.network_id IS NULL OR b.metadata_generation<>$1
   OR (NOT b.is_carried_prior AND (
     b.matched_generation IS NULL
     OR b.source_matches<>1
     OR b.source_id IS DISTINCT FROM b.source_coordinates->>'source_id'
     OR (NOT b.is_product AND NOT b.is_tier AND NOT b.is_native AND (b.document_json->'source_scope'->>'organization_id') IS DISTINCT FROM (b.document_json->>'source_key'))
     OR (b.document_json->>'producer_id'='registry-fhir-catalog-v1' AND (
       b.document_json->'source_scope'->>'source_generation' IS DISTINCT FROM b.matched_generation
       OR coalesce(b.source_profile,'') NOT IN ('published_normalized','legacy_published_normalized')))
     OR (NOT b.is_product AND NOT b.is_tier AND NOT b.is_native AND (b.document_json->>'evidence_sha256') IS DISTINCT FROM (o.document_json->>'source_hash'))
     OR (b.is_product AND (product.record_key IS NULL
       OR product.record_json->'archived' IS DISTINCT FROM 'false'::jsonb
       OR product.record_json->>'network_id' IS DISTINCT FROM b.network_id::text
       OR product.record_json->'source_scope_json' IS DISTINCT FROM b.document_json->'source_scope'
       OR product.record_revision::text IS DISTINCT FROM b.document_json->>'revision'
       OR b.source_profile IS DISTINCT FROM 'retained_normalized'
       OR b.source_complete IS DISTINCT FROM 'true'::jsonb
       OR b.document_json->'source_scope'->>'product_network_id' IS DISTINCT FROM b.network_id::text
       OR b.document_json->>'source_key' IS DISTINCT FROM 'InsurancePlan/'||(b.document_json->'source_scope'->>'insurance_plan_id')
       OR b.document_json->>'source_system' IS DISTINCT FROM product.record_json->>'source_system'
       OR b.document_json->>'source_id' IS DISTINCT FROM product.record_json->>'source_id'
       OR b.document_json->>'dataset_schema' IS DISTINCT FROM product.record_json->>'dataset_schema'
       OR b.document_json->>'dataset_id' IS DISTINCT FROM product.record_json->>'dataset_id'
       OR b.document_json->>'producer_id' IS DISTINCT FROM product.record_json->>'producer_id'
       OR b.document_json->>'edition_id' IS DISTINCT FROM product.record_json->>'edition_id'
       OR b.document_json->>'source_key' IS DISTINCT FROM product.record_json->>'source_key'
       OR b.document_json->>'evidence_id' IS DISTINCT FROM product.record_json->>'evidence_id'
       OR b.document_json->>'evidence_sha256' IS DISTINCT FROM product.record_json->>'evidence_sha256'))
     OR (b.document_json->>'status') IS DISTINCT FROM b.source_status
     OR CASE WHEN NOT pg_input_is_valid(b.document_json->>'accepted_at','timestamptz') THEN true
       ELSE (b.document_json->>'accepted_at')::timestamptz IS DISTINCT FROM b.accepted_at END
     OR b.document_json->>'source_system' IS DISTINCT FROM b.source_coordinates->>'source_system'
     OR b.document_json->>'source_id' IS DISTINCT FROM b.source_coordinates->>'source_id'
     OR b.document_json->>'dataset_schema' IS DISTINCT FROM b.source_coordinates->>'dataset_schema'
     OR b.document_json->>'dataset_id' IS DISTINCT FROM b.source_coordinates->>'dataset_id'
     OR b.document_json->>'producer_id' IS DISTINCT FROM b.source_coordinates->>'producer_id'
     OR b.document_json->>'edition_id' IS DISTINCT FROM b.source_coordinates->>'edition_id'))"""
)

# Split into total-cost count(*)>0 arms so PostgreSQL plans Hash Joins and Hash Anti Joins for FHIR edge checks
# rather than per-row correlated SubPlans under EXISTS's startup bias; rare manual checks stay in Arm 1, and
# edge_obs materializes lazily only when non-product FHIR bindings are present and structural checks pass.
_RELATIONSHIPS_SQL = (
    _SOURCE_BINDINGS_CTE
    + """, relationship_bindings AS MATERIALIZED (
 SELECT metadata_generation,network_id,binding_id,source_id,matched_generation,is_native,is_product,is_tier,is_carried_prior,
   document_json->>'source_key' AS source_key,document_json->'source_scope'->>'insurance_plan_id' AS insurance_plan_id
 FROM source_bindings
)
SELECT (
 (SELECT count(*)>0 FROM {namespace}.registry_fhir_catalog_relationship r
   LEFT JOIN {namespace}.registry_fhir_catalog_network n USING(metadata_generation,network_id)
   LEFT JOIN relationship_bindings b
     ON b.metadata_generation=r.metadata_generation AND b.binding_id=r.binding_id
    AND b.network_id=r.network_id AND b.source_id=r.source_id
   WHERE n.network_id IS NULL
     OR r.metadata_generation<>$1
     OR (r.source_id<>'registry-manual' AND (b.binding_id IS NULL OR (NOT b.is_carried_prior AND b.matched_generation IS DISTINCT FROM r.source_generation)))
     OR (r.source_id<>'registry-manual' AND b.binding_id IS NOT NULL AND NOT b.is_carried_prior AND NOT b.is_tier AND NOT b.is_native AND b.is_product IS NULL)
     OR (r.source_id='registry-manual' AND (r.binding_id IS NOT NULL OR r.source_generation<>$4))
     OR (r.source_id='registry-manual' AND NOT EXISTS(SELECT FROM {control}.registry_approved_record a
       WHERE a.approved_revision=$2 AND a.record_kind='company_links' AND a.record_key=r.company_id::text
         AND a.record_json->'archived'='false'::jsonb AND a.record_json->'network_ids' @> jsonb_build_array(r.network_id)))
     OR (r.source_id='registry-manual' AND r.company_id IS NOT NULL AND NOT EXISTS(SELECT FROM {control}.registry_approved_record a
       WHERE a.approved_revision=$2 AND a.record_kind='company' AND a.record_key=r.company_id::text
         AND a.record_json->'archived'='false'::jsonb AND a.record_json->>'display_name'=r.document_json->'company'->>'display_name'))
     OR (r.source_id='registry-manual' AND r.group_id IS NOT NULL AND NOT EXISTS(SELECT FROM {control}.registry_approved_record a
       WHERE a.approved_revision=$2 AND a.record_kind='group' AND a.record_key=r.group_id::text
         AND a.record_json->'archived'='false'::jsonb AND a.record_json->>'display_name'=r.document_json->'group'->>'display_name'
         AND a.record_json->>'group_kind'=r.document_json->'group'->>'group_kind')))
 OR (EXISTS(SELECT 1 FROM relationship_bindings WHERE is_carried_prior) AND (
   SELECT count(*)>0 FROM {namespace}.registry_fhir_catalog_relationship r
   JOIN relationship_bindings b
     ON b.metadata_generation=r.metadata_generation AND b.binding_id=r.binding_id
    AND b.network_id=r.network_id AND b.source_id=r.source_id
   WHERE r.source_id<>'registry-manual' AND b.is_carried_prior AND ({carried_relationship_invalid_expr})))
 OR (EXISTS(SELECT 1 FROM relationship_bindings WHERE NOT is_carried_prior AND NOT is_tier AND NOT is_native AND is_product IS FALSE) AND (
   WITH edge_obs AS MATERIALIZED (
     SELECT source_generation,
       document_json->>'network_resource_id' AS network_resource_id,
       document_json->>'plan_resource_id' AS plan_resource_id,
       resource_type||'/'||resource_id||(document_json->>'scope_path') AS plan_scope_path,
       document_json->>'plan_name' AS plan_name,
       document_json->>'valid_from' AS valid_from,
       document_json->>'valid_to' AS valid_to,
       document_json->>'owner_ref' AS owner_ref,
       document_json->>'administrator_ref' AS administrator_ref
     FROM {namespace}.registry_fhir_catalog_observation
     WHERE observation_kind='edge' AND document_json->>'network_resource_id' IS NOT NULL
   )
   SELECT count(*)>0 FROM (
     SELECT r.source_generation,r.metadata_generation,r.binding_id,r.network_id,r.source_id,
       r.document_json#>>'{{plan,resource_id}}' AS plan_resource_id,
       r.document_json#>>'{{plan,scope_path}}' AS plan_scope_path,
       r.document_json#>>'{{plan,display_name}}' AS plan_display_name,
       r.document_json#>>'{{plan,valid_from}}' AS plan_valid_from,
       r.document_json#>>'{{plan,valid_to}}' AS plan_valid_to,
       r.document_json->>'company_role' AS company_role,
       r.document_json->>'organization_reference' AS organization_reference
     FROM {namespace}.registry_fhir_catalog_relationship r
     WHERE r.source_id<>'registry-manual'
     OFFSET 0
   ) r
   JOIN relationship_bindings b
     ON b.metadata_generation=r.metadata_generation AND b.binding_id=r.binding_id
    AND b.network_id=r.network_id AND b.source_id=r.source_id
   WHERE NOT b.is_carried_prior AND NOT b.is_tier AND NOT b.is_native AND b.is_product IS FALSE
     AND NOT EXISTS(SELECT FROM edge_obs o
       WHERE o.source_generation=r.source_generation
         AND o.network_resource_id=b.source_key
         AND coalesce(o.plan_resource_id,'')=coalesce(r.plan_resource_id,'')
         AND o.plan_resource_id IS NOT DISTINCT FROM r.plan_resource_id
         AND (o.plan_resource_id IS NULL OR (
           r.plan_scope_path=o.plan_scope_path
           AND r.plan_display_name IS NOT DISTINCT FROM o.plan_name
           AND r.plan_valid_from IS NOT DISTINCT FROM o.valid_from
           AND r.plan_valid_to IS NOT DISTINCT FROM o.valid_to))
         AND CASE r.company_role WHEN 'insurer' THEN o.owner_ref
           WHEN 'administrator' THEN o.administrator_ref END
           IS NOT DISTINCT FROM r.organization_reference)))
 OR (EXISTS(SELECT 1 FROM relationship_bindings WHERE NOT is_carried_prior AND NOT is_tier AND NOT is_native AND is_product IS TRUE) AND (
   SELECT count(*)>0 FROM {namespace}.registry_fhir_catalog_relationship r
   JOIN relationship_bindings b
     ON b.metadata_generation=r.metadata_generation AND b.binding_id=r.binding_id
    AND b.network_id=r.network_id AND b.source_id=r.source_id
   WHERE r.source_id<>'registry-manual' AND NOT b.is_carried_prior AND NOT b.is_tier AND NOT b.is_native AND b.is_product IS TRUE
     AND NOT EXISTS(SELECT FROM {namespace}.registry_fhir_catalog_observation o
       WHERE o.source_generation=r.source_generation AND o.observation_kind='edge'
         AND o.resource_type='InsurancePlan'
         AND o.resource_id=b.insurance_plan_id
         AND o.document_json->>'scope_path' ~ '^/normalized_aggregate/(0|[1-9][0-9]*)$'
         AND coalesce(o.document_json->>'plan_resource_id','')=coalesce(r.document_json#>>'{{plan,resource_id}}','')
         AND o.document_json->>'plan_resource_id' IS NOT DISTINCT FROM (r.document_json#>>'{{plan,resource_id}}')
         AND (o.document_json->>'plan_resource_id' IS NULL OR (
           (r.document_json#>>'{{plan,scope_path}}')=o.resource_type||'/'||o.resource_id||(o.document_json->>'scope_path')
           AND (r.document_json#>>'{{plan,display_name}}') IS NOT DISTINCT FROM o.document_json->>'plan_name'
           AND (r.document_json#>>'{{plan,valid_from}}') IS NOT DISTINCT FROM o.document_json->>'valid_from'
           AND (r.document_json#>>'{{plan,valid_to}}') IS NOT DISTINCT FROM o.document_json->>'valid_to'))
         AND CASE r.document_json->>'company_role' WHEN 'insurer' THEN o.document_json->>'owner_ref'
           WHEN 'administrator' THEN o.document_json->>'administrator_ref' END
           IS NOT DISTINCT FROM r.document_json->>'organization_reference')))
) AS invalid"""
)


# Every approved retained product projects at least its binding row (keyed by the approved record key);
# its relationships may legitimately be absent when none resolve to the product network.
_PRODUCTS_SQL = """SELECT count(*)>0 AS invalid FROM {control}.registry_approved_record a
 WHERE a.approved_revision=$2 AND a.record_kind='network_binding' AND a.record_json->'archived'='false'::jsonb
   AND a.record_json->>'source_system'='fhir'
   AND (a.record_json->'source_scope_json' ? 'insurance_plan_id' OR a.record_json->>'source_key' LIKE 'InsurancePlan/%')
   AND NOT EXISTS(SELECT FROM {namespace}.registry_fhir_catalog_binding b WHERE b.metadata_generation=$1
     AND b.binding_id=CASE WHEN pg_input_is_valid(a.record_key,'uuid') THEN a.record_key::uuid END)"""


async def _resolve_prior_catalog_namespace(connection, control: str, snapshot, inputs=None) -> str | None:
    """Resolve the predecessor catalog schema for verifying disappeared-network last_good carry rows."""
    del inputs
    custody = snapshot.get("custody_json")
    custody_map = json.loads(custody) if type(custody) is str else custody
    prior_schema = None
    if type(custody_map) is dict and type(custody_map.get("preparation")) is dict:
        prior_generation = custody_map["preparation"].get("previous_metadata_generation")
        if prior_generation is None:
            return None
        if type(prior_generation) is str and re.fullmatch(r"[0-9a-f]{64}", prior_generation):
            prior_schema = await connection.fetchval(
                f"SELECT schema_name FROM {control}.registry_fhir_catalog_snapshot WHERE metadata_generation=$1",
                prior_generation,
            )
    elif await connection.fetchval("SELECT to_regclass($1) IS NOT NULL", f"{control}.network_serving_control"):
        prior_schema = await connection.fetchval(
            f"SELECT s.schema_name FROM {control}.network_serving_control c "
            f"JOIN {control}.registry_fhir_catalog_snapshot s "
            "ON s.metadata_generation=c.metadata_generation AND s.published_at IS NOT NULL "
            "WHERE c.id=1 AND s.metadata_generation<>$1",
            snapshot["metadata_generation"],
        )
    if prior_schema is None:
        return None
    prior_namespace = storage_identifier(prior_schema)
    has_prior_binding = await connection.fetchval(
        "SELECT to_regclass($1) IS NOT NULL",
        f"{prior_namespace}.registry_fhir_catalog_binding",
    )
    return prior_namespace if has_prior_binding else None


def _carried_catalog_expressions(namespace: str, prior_namespace: str | None) -> tuple[str, str]:
    if prior_namespace is None:
        return "false", "true"
    carried_binding = (
        "(m.matched_generation IS NULL AND b.document_json->>'status'='last_good' "
        f"AND NOT EXISTS(SELECT 1 FROM {namespace}.registry_fhir_catalog_binding cur_b "
        "WHERE cur_b.metadata_generation=$1 AND cur_b.network_id=b.network_id AND cur_b.document_json->>'status'='current') "
        f"AND EXISTS(SELECT 1 FROM ONLY {prior_namespace}.registry_fhir_catalog_binding prev_b "
        "WHERE prev_b.binding_id=b.binding_id AND prev_b.network_id=b.network_id AND prev_b.source_id=b.source_id "
        "AND (prev_b.document_json - 'status')=(b.document_json - 'status')))"
    )
    carried_rel_invalid = (
        f"NOT EXISTS(SELECT 1 FROM ONLY {prior_namespace}.registry_fhir_catalog_relationship prev_r "
        "WHERE prev_r.relationship_id=r.relationship_id AND prev_r.network_id=r.network_id "
        "AND prev_r.binding_id=r.binding_id AND prev_r.source_id=r.source_id "
        "AND prev_r.source_generation=r.source_generation AND prev_r.document_json=r.document_json)"
    )
    return carried_binding, carried_rel_invalid


def _validation_check_specs(
    namespace, generation, inputs, control_schema, delta_positive_generations=(), *, prior_namespace=None
) -> tuple[tuple[str, str, tuple], ...]:
    control = storage_identifier(control_schema)
    carried_binding_expr, carried_relationship_invalid_expr = _carried_catalog_expressions(namespace, prior_namespace)
    approved_revision = inputs["metadata_approved_revision"]
    source_vector = canonical_json(inputs["source_vector_json"])
    return (
        ("networks", _NETWORKS_SQL.format(namespace=namespace, control=control), (generation, approved_revision)),
        ("sources", _SOURCES_SQL.format(namespace=namespace), (source_vector, delta_positive_generations)),
        ("products", _PRODUCTS_SQL.format(namespace=namespace, control=control), (generation, approved_revision)),
        ("observation_totals", _OBSERVATION_TOTALS_SQL.format(namespace=namespace), ()),
        (
            "bindings",
            _BINDINGS_SQL.format(namespace=namespace, control=control, carried_binding_expr=carried_binding_expr),
            (generation, approved_revision, source_vector),
        ),
        (
            "relationships",
            _RELATIONSHIPS_SQL.format(
                namespace=namespace,
                control=control,
                carried_binding_expr=carried_binding_expr,
                carried_relationship_invalid_expr=carried_relationship_invalid_expr,
            ),
            (generation, approved_revision, source_vector, inputs["mapping_sha256"]),
        ),
    )


async def _validate_sets(
    connection, namespace, generation, inputs, control_schema, delta_positive_generations=(), *, prior_namespace=None
):
    if hasattr(connection, "is_in_transaction") and connection.is_in_transaction():
        await connection.execute("SET LOCAL work_mem = '256MB'")
    checks = _validation_check_specs(
        namespace,
        generation,
        inputs,
        control_schema,
        delta_positive_generations,
        prior_namespace=prior_namespace,
    )
    for _name, query, params in checks:
        if await connection.fetchval(query, *params):
            _invalid("set_validation_failed")


def _content_digest(tables):
    content_by_table = {
        table: {field: report[field] for field in ("rows", "sha256")} for table, report in tables.items()
    }
    return hashlib.sha256(canonical_json(content_by_table).encode()).hexdigest()


def _accounting(table, rows, byte_count):
    """Report one table in the retained record shape."""
    # sha256 is an accounting digest of the table name, rows and bytes, not a hash of row content.
    accounting = canonical_json({"table": table, "rows": rows, "bytes": byte_count})
    return {
        "rows": rows,
        "sha256": hashlib.sha256(accounting.encode()).hexdigest(),
        "batches": -(-rows // PAGE_ROWS),
        "bytes": byte_count,
    }


async def _account_tables(connection, namespace):
    """Count rows and stored row bytes in one statement; primary keys already exclude duplicates."""
    # Row datum sizes, not relation file sizes: re-sealing the same rows must reproduce the same report.
    columns = ",".join(
        f"(SELECT row(count(*),coalesce(sum(pg_column_size(stored)),0)::bigint) FROM {namespace}.{table} stored)"
        for table in _TABLES
    )
    counts = await connection.fetchrow(f"SELECT {columns}")
    return {table: _accounting(table, *counts[index]) for index, table in enumerate(_TABLES)}


async def _validate_sources(connection, namespace):
    """Check stored descriptors and identify verified positive-observation exceptions."""
    source_rows = await connection.fetch(
        f"SELECT to_jsonb(stored)::text AS document FROM {namespace}.registry_fhir_catalog_source stored"
    )
    delta_positive_generations = []
    for source in source_rows:
        document = json.loads(source["document"])
        _source_document(document)
        descriptor = document["descriptor_json"]
        if descriptor["profile"] == "published_normalized" and descriptor["complete"] is False:
            validated = validate_fhir_catalog_source_descriptor(descriptor)
            if not is_delta_positive_catalog_descriptor(validated):
                _invalid("source_invalid")
            delta_positive_generations.append(document["source_generation"])
    return delta_positive_generations


async def _validate_prior_networks(connection, namespace, control, inputs):
    """Refuse a successor that drops a network the serving generation still publishes."""
    if "imported_source_inventory" in inputs:
        return
    prior = await connection.fetchrow(
        f"SELECT c.metadata_generation,s.schema_name FROM {control}.network_serving_control c "
        f"LEFT JOIN {control}.registry_fhir_catalog_snapshot s "
        "ON s.metadata_generation=c.metadata_generation AND s.published_at IS NOT NULL WHERE c.id=1"
    )
    if prior is None or prior["metadata_generation"] is None:
        return
    if prior["schema_name"] is None:
        _invalid("snapshot_unavailable")
    if await connection.fetchval(
        f"SELECT EXISTS(SELECT FROM {storage_identifier(prior['schema_name'])}.registry_fhir_catalog_network prior "
        f"LEFT JOIN {namespace}.registry_fhir_catalog_network candidate USING(network_id) "
        "WHERE candidate.network_id IS NULL)"
    ):
        _invalid("observation_history_changed")


async def _account_and_validate_sets(
    connection, namespace, generation, inputs, control_schema, delta_positive_generations, *, prior_namespace
):
    pool_factory = current_catalog_validation_pool_factory()
    if pool_factory is not None and isinstance(connection, (asyncpg.Connection, asyncpg.pool.PoolConnectionProxy)):
        if connection.is_in_transaction():
            await connection.execute("SET LOCAL idle_in_transaction_session_timeout = '0'")
            await connection.execute("SET LOCAL work_mem = '256MB'")
        check_specs = _validation_check_specs(
            namespace,
            generation,
            inputs,
            control_schema,
            delta_positive_generations,
            prior_namespace=prior_namespace,
        )
        return await run_parallel_catalog_validation(
            pool_factory,
            namespace,
            check_specs,
            account_fn=_account_tables,
            invalid_fn=_invalid,
            fused_observation_sql=_OBSERVATION_TOTALS_AND_ACCOUNTING_SQL.format(namespace=namespace),
            table_account_fn=_accounting,
        )
    accounting_by_table = await _account_tables(connection, namespace)
    await _validate_sets(
        connection,
        namespace,
        generation,
        inputs,
        control_schema,
        delta_positive_generations,
        prior_namespace=prior_namespace,
    )
    return accounting_by_table


async def validate_fhir_catalog_candidate(connection, copy_target, snapshot, *, control_schema, standing_grant=None):
    """Account and validate complete candidate data after the writer fence."""
    generation = metadata_generation(snapshot)
    if snapshot["metadata_generation"] != generation or snapshot["schema_name"] != copy_target.schema_name:
        _invalid("inputs_changed")
    namespace = storage_identifier(copy_target.schema_name)
    inputs = snapshot_inputs(snapshot)
    if standing_grant is not None:
        from process.registry_fhir_catalog_grant import FHIRCatalogStandingGrant

        if (
            type(standing_grant) is not FHIRCatalogStandingGrant
            or standing_grant.sha256 != inputs["standing_grant_sha256"]
        ):
            _invalid("inputs_changed")
    fingerprints = await approved_fhir_catalog_fingerprints(
        connection, (inputs["metadata_approved_revision"],), control_schema=control_schema
    )
    if fingerprints[inputs["metadata_approved_revision"]] != {
        "metadata": inputs["mapping_sha256"],
        "membership": inputs["membership_mapping_sha256"],
    }:
        _invalid("inputs_changed")
    delta_positive_generations = await _validate_sources(connection, namespace)
    control = storage_identifier(control_schema)
    prior_namespace = await _resolve_prior_catalog_namespace(connection, control, snapshot, inputs)
    accounting_by_table = await _account_and_validate_sets(
        connection,
        namespace,
        generation,
        inputs,
        control_schema,
        delta_positive_generations,
        prior_namespace=prior_namespace,
    )
    await _validate_prior_networks(connection, namespace, control, inputs)
    return {
        "metadata_generation": generation,
        "inputs": inputs,
        "tables": accounting_by_table,
        "content_sha256": _content_digest(accounting_by_table),
    }


def verify_fhir_catalog_validation(snapshot, validation):
    """Check the retained logical inputs and complete content accounting."""
    if type(validation) is not dict or set(validation) != {"metadata_generation", "inputs", "tables", "content_sha256"}:
        _invalid("validation_invalid")
    generation = metadata_generation(snapshot)
    expected_by_field = snapshot_inputs(snapshot)
    retained_by_field = validation["inputs"]
    if type(retained_by_field) is not dict:
        _invalid("inputs_changed")
    if "imported_source_inventory" in expected_by_field:
        expected_by_field = {**expected_by_field, "network_generation": None, "manifest_sha256": None}
        retained_by_field = {**retained_by_field, "network_generation": None, "manifest_sha256": None}
    if (
        snapshot["metadata_generation"] != generation
        or validation["metadata_generation"] != generation
        or retained_by_field != expected_by_field
    ):
        _invalid("inputs_changed")
    tables = validation["tables"]
    if type(tables) is not dict or set(tables) != set(_TABLES):
        _invalid("validation_invalid")
    for report in tables.values():
        if type(report) is not dict or set(report) != {"rows", "sha256", "batches", "bytes"}:
            _invalid("validation_invalid")
        _digest(report["sha256"])
        if any(type(report[field]) is not int or report[field] < 0 for field in ("rows", "batches", "bytes")):
            _invalid("validation_invalid")
        if not (report["rows"] >= report["batches"] >= bool(report["rows"])):
            _invalid("validation_invalid")
    if validation["content_sha256"] != _content_digest(tables):
        _invalid("validation_invalid")
    accounting = snapshot.get("accounting_json")
    if type(accounting) is str:
        accounting = json.loads(accounting)
    expected_accounting_by_key = dict(tables)
    if "imported_source_inventory" in expected_by_field:
        expected_accounting_by_key["imported_source_inventory"] = expected_by_field["imported_source_inventory"]
    if accounting is not None and accounting != expected_accounting_by_key:
        _invalid("inputs_changed")
