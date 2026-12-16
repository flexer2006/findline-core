SELECT
    sg.logical_index_id,
    li.tenant_id
FROM findline_auth.subject_grants sg
JOIN findline_auth.logical_indexes li ON sg.logical_index_id = li.logical_index_id
JOIN findline_auth.subjects s ON sg.subject_id = s.subject_id
JOIN findline_auth.tenants t ON li.tenant_id = t.tenant_id
WHERE sg.subject_id = $1
  AND sg.status = 'ACTIVE'
  AND s.status = 'ACTIVE'
  AND li.status IN ('ACTIVE', 'READ_ONLY')
  AND t.status = 'ACTIVE'
  AND (sg.expires_at IS NULL OR sg.expires_at > NOW())
ORDER BY sg.grant_id;
