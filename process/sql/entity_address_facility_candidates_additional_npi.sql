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
            a.additional_npi::bigint AS candidate_npi,
            'hospital_pecos_additional_npi'::varchar AS candidate_method,
            18::int AS candidate_priority,
            0.975::double precision AS match_confidence,
            jsonb_build_object(
                'source', 'provider_enrollment_ffs_additional_npi',
                'matched_on', 'hospital_ccn_enrollment_additional_npi',
                'enrollment_id', h.enrollment_id
            ) AS evidence
          FROM target
          JOIN {{DB_SCHEMA}}.provider_enrollment_hospital AS h
            ON h.enrollment_id IS NOT NULL
           AND (
                regexp_replace(UPPER(COALESCE(h.ccn, '')), '[^A-Z0-9]', '', 'g') = regexp_replace(UPPER(COALESCE(COALESCE(NULLIF(target.medicare_ccn, ''), target.facility_anchor_id), '')), '[^A-Z0-9]', '', 'g')
                OR regexp_replace(UPPER(COALESCE(h.cah_or_hospital_ccn, '')), '[^A-Z0-9]', '', 'g') = regexp_replace(UPPER(COALESCE(COALESCE(NULLIF(target.medicare_ccn, ''), target.facility_anchor_id), '')), '[^A-Z0-9]', '', 'g')
           )
          JOIN {{DB_SCHEMA}}.provider_enrollment_ffs_additional_npi AS a
            ON a.enrollment_id = h.enrollment_id
           AND a.additional_npi IS NOT NULL
         WHERE target.facility_type = 'Hospital'

        UNION ALL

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
            a.additional_npi::bigint AS candidate_npi,
            'fqhc_pecos_additional_npi'::varchar AS candidate_method,
            28::int AS candidate_priority,
            0.97::double precision AS match_confidence,
            jsonb_build_object(
                'source', 'provider_enrollment_ffs_additional_npi',
                'matched_on', 'fqhc_ccn_enrollment_additional_npi',
                'enrollment_id', f.enrollment_id
            ) AS evidence
          FROM target
          JOIN {{DB_SCHEMA}}.provider_enrollment_fqhc AS f
            ON f.enrollment_id IS NOT NULL
           AND regexp_replace(UPPER(COALESCE(f.ccn, '')), '[^A-Z0-9]', '', 'g') = regexp_replace(UPPER(COALESCE(target.medicare_ccn, '')), '[^A-Z0-9]', '', 'g')
          JOIN {{DB_SCHEMA}}.provider_enrollment_ffs_additional_npi AS a
            ON a.enrollment_id = f.enrollment_id
           AND a.additional_npi IS NOT NULL
         WHERE target.facility_type = 'FQHC'
           AND COALESCE(target.medicare_ccn, '') <> ''
