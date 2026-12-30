        SELECT
            target.location_key,
            target.address_key,
            target.facility_anchor_id,
            target.facility_type,
            target.entity_name,
            target.first_line,
            target.city_name,
            target.state_name,
            target.postal_code,
            target.telephone_number,
            source_fa.npi::bigint AS candidate_npi,
            'fqhc_sibling_source_npi'::varchar AS candidate_method,
            85::int AS candidate_priority,
            0.88::double precision AS match_confidence,
            jsonb_build_object('source', 'facility_anchor', 'matched_on', 'hrsa_parent_sibling') AS evidence
          FROM target
          JOIN {{DB_SCHEMA}}.facility_anchor AS source_fa
            ON source_fa.npi IS NOT NULL
           AND source_fa.id <> target.facility_anchor_id
           AND source_fa.facility_type = 'FQHC'
           AND (
                (
                    COALESCE(target.health_center_number, '') <> ''
                    AND to_jsonb(source_fa)->>'health_center_number' = target.health_center_number
                )
                OR (
                    COALESCE(target.health_center_organization_id, '') <> ''
                    AND to_jsonb(source_fa)->>'health_center_organization_id' = target.health_center_organization_id
                )
           )
         WHERE target.facility_type = 'FQHC'
