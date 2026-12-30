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
            h.npi::bigint AS candidate_npi,
            'hospital_ccn_match'::varchar AS candidate_method,
            10::int AS candidate_priority,
            0.99::double precision AS match_confidence,
            jsonb_build_object('source', 'provider_enrollment_hospital', 'matched_on', 'ccn') AS evidence
          FROM target
          JOIN {{DB_SCHEMA}}.provider_enrollment_hospital AS h
            ON h.npi IS NOT NULL
           AND (
                regexp_replace(UPPER(COALESCE(h.ccn, '')), '[^A-Z0-9]', '', 'g') = regexp_replace(UPPER(COALESCE(COALESCE(NULLIF(target.medicare_ccn, ''), target.facility_anchor_id), '')), '[^A-Z0-9]', '', 'g')
                OR regexp_replace(UPPER(COALESCE(h.cah_or_hospital_ccn, '')), '[^A-Z0-9]', '', 'g') = regexp_replace(UPPER(COALESCE(COALESCE(NULLIF(target.medicare_ccn, ''), target.facility_anchor_id), '')), '[^A-Z0-9]', '', 'g')
           )
         WHERE target.facility_type = 'Hospital'
