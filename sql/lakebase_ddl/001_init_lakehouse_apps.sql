-- Canonical PostgreSQL 17 DDL for Lakebase audit persistence in database `lakehouse_apps`.
-- Idempotent schema, table, composite index, and fail-closed Row-Level Security (RLS) policy.
-- Session isolation relies on transaction-local `SELECT set_config('app.user', $1, true)`.

CREATE SCHEMA IF NOT EXISTS workbench;

CREATE TABLE IF NOT EXISTS workbench.lakebase_audit_records (
    record_id UUID PRIMARY KEY
    , record_type TEXT NOT NULL CHECK (
        record_type IN ('PARITY_RUN', 'BENCHMARK_SNAPSHOT', 'USER_FILTER_PRESET')
    )
    , owner_email TEXT NOT NULL
    , created_at_utc TIMESTAMPTZ NOT NULL
    , payload_json JSONB NOT NULL
    , schema_version TEXT NOT NULL DEFAULT '1.0.0'
);

CREATE INDEX IF NOT EXISTS idx_lakebase_audit_records_owner_type_created
    ON workbench.lakebase_audit_records (
        owner_email
        , record_type
        , created_at_utc DESC
    );

ALTER TABLE workbench.lakebase_audit_records ENABLE ROW LEVEL SECURITY;
ALTER TABLE workbench.lakebase_audit_records FORCE ROW LEVEL SECURITY;

DROP POLICY IF EXISTS lakebase_audit_records_owner_isolation
    ON workbench.lakebase_audit_records;

CREATE POLICY lakebase_audit_records_owner_isolation
    ON workbench.lakebase_audit_records
    FOR ALL
    USING (owner_email = NULLIF(current_setting('app.user', true), ''))
    WITH CHECK (owner_email = NULLIF(current_setting('app.user', true), ''));
