DROP INDEX IF EXISTS findline_auth.idx_subject_grants_active_lookup;
DROP INDEX IF EXISTS findline_auth.uq_active_subject_index;
DROP TABLE IF EXISTS findline_auth.subject_grants;
DROP TABLE IF EXISTS findline_auth.subjects;
DROP INDEX IF EXISTS findline_auth.idx_logical_indexes_tenant;
DROP TABLE IF EXISTS findline_auth.logical_indexes;
DROP TABLE IF EXISTS findline_auth.tenants;
DROP SCHEMA IF EXISTS findline_auth CASCADE;
