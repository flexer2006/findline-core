CREATE EXTENSION IF NOT EXISTS pgcrypto;

CREATE SCHEMA IF NOT EXISTS findline_auth;

CREATE TABLE IF NOT EXISTS findline_auth.tenants (
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    tenant_id VARCHAR(64) PRIMARY KEY,
    name VARCHAR(128) NOT NULL,
    status VARCHAR(16) NOT NULL DEFAULT 'ACTIVE' CHECK (status IN ('ACTIVE', 'SUSPENDED', 'ARCHIVED'))
);

CREATE TABLE IF NOT EXISTS findline_auth.logical_indexes (
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    retention_days INTEGER NOT NULL DEFAULT 90 CHECK (retention_days > 0),
    logical_index_id VARCHAR(64) PRIMARY KEY,
    tenant_id VARCHAR(64) NOT NULL REFERENCES findline_auth.tenants(tenant_id) ON DELETE RESTRICT,
    name VARCHAR(128) NOT NULL,
    status VARCHAR(16) NOT NULL DEFAULT 'ACTIVE' CHECK (status IN ('ACTIVE', 'READ_ONLY', 'DELETED')),
    description TEXT
);

CREATE INDEX IF NOT EXISTS idx_logical_indexes_tenant 
ON findline_auth.logical_indexes (tenant_id);

CREATE TABLE IF NOT EXISTS findline_auth.subjects (
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    subject_id VARCHAR(64) PRIMARY KEY,
    tenant_id VARCHAR(64) REFERENCES findline_auth.tenants(tenant_id) ON DELETE RESTRICT,
    subject_type VARCHAR(32) NOT NULL CHECK (subject_type IN ('USER', 'SERVICE_ACCOUNT', 'SYSTEM_PIPELINE')),
    display_name VARCHAR(128) NOT NULL,
    status VARCHAR(16) NOT NULL DEFAULT 'ACTIVE' CHECK (status IN ('ACTIVE', 'SUSPENDED', 'DEPRECATED'))
);

CREATE TABLE IF NOT EXISTS findline_auth.subject_grants (
    grant_id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    expires_at TIMESTAMPTZ,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    revoked_at TIMESTAMPTZ,
    subject_id VARCHAR(64) NOT NULL REFERENCES findline_auth.subjects(subject_id) ON DELETE CASCADE,
    logical_index_id VARCHAR(64) NOT NULL REFERENCES findline_auth.logical_indexes(logical_index_id) ON DELETE CASCADE,
    status VARCHAR(16) NOT NULL DEFAULT 'ACTIVE' CHECK (status IN ('ACTIVE', 'REVOKED')),
    granted_by VARCHAR(128) NOT NULL,
    revoked_by VARCHAR(128)
);

CREATE UNIQUE INDEX IF NOT EXISTS uq_active_subject_index 
ON findline_auth.subject_grants (subject_id, logical_index_id) 
WHERE status = 'ACTIVE';

CREATE INDEX IF NOT EXISTS idx_subject_grants_active_lookup 
ON findline_auth.subject_grants (subject_id, logical_index_id, expires_at) 
WHERE status = 'ACTIVE';
