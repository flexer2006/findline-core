SELECT
    EXISTS (
        SELECT 1
        FROM findline_auth.subjects s
        WHERE s.subject_id = $3
          AND s.status = 'ACTIVE'
          AND (
              (s.subject_type = 'SYSTEM_PIPELINE' AND (s.tenant_id IS NULL OR s.tenant_id = $1))
              OR EXISTS (
                  SELECT 1
                  FROM findline_auth.subject_grants sg
                  WHERE sg.subject_id = s.subject_id
                    AND sg.logical_index_id = $2
                    AND sg.status = 'ACTIVE'
                    AND (sg.expires_at IS NULL OR sg.expires_at > NOW())
              )
          )
    ) AS subject_authorized,
    EXISTS (
        SELECT 1
        FROM findline_auth.logical_indexes li
        JOIN findline_auth.tenants t ON li.tenant_id = t.tenant_id
        WHERE li.logical_index_id = $2
          AND li.tenant_id = $1
          AND li.status = 'ACTIVE'
          AND t.status = 'ACTIVE'
    ) AS index_valid;
