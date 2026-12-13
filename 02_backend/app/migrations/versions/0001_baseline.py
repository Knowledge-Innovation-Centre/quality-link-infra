"""baseline: schema as of the former 00_postgres/00_init.sql + 01..06

Idempotent on purpose: it runs both on an empty database and on deployments
initialised from the old 00_postgres/*.sql files (with any subset of the
01..06 migrations applied by hand), bringing either to the same schema.
Later migrations need not be idempotent.

Revision ID: 0001
Revises:
Create Date: 2026-12-13
"""
from alembic import op

revision = "0001"
down_revision = None
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.execute("""
    CREATE EXTENSION IF NOT EXISTS "uuid-ossp";

    CREATE TABLE IF NOT EXISTS provider (
        provider_uuid UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
        deqar_id VARCHAR,
        eter_id VARCHAR,
        base_id INTEGER,
        schac_code VARCHAR,
        metadata JSONB,
        manifest_json JSONB,
        name_concat VARCHAR,
        provider_name VARCHAR,
        last_deqar_pull TIMESTAMP WITH TIME ZONE,
        last_manifest_pull TIMESTAMP WITH TIME ZONE,
        created_at TIMESTAMP WITH TIME ZONE DEFAULT NOW(),
        updated_at TIMESTAMP WITH TIME ZONE DEFAULT NOW()
    );

    CREATE TABLE IF NOT EXISTS source_version (
        source_version_uuid UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
        provider_uuid UUID NOT NULL,
        version_date DATE NOT NULL,
        version_id INTEGER NOT NULL,
        source_json JSONB NOT NULL,
        source_uuid_json JSONB NOT NULL,
        created_at TIMESTAMP WITH TIME ZONE DEFAULT NOW(),
        updated_at TIMESTAMP WITH TIME ZONE DEFAULT NOW(),
        FOREIGN KEY (provider_uuid) REFERENCES provider(provider_uuid) ON DELETE CASCADE
    );

    CREATE TABLE IF NOT EXISTS source (
        source_uuid UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
        source_version_uuid UUID NOT NULL,
        source_id VARCHAR,
        source_name VARCHAR,
        source_path VARCHAR,
        source_type VARCHAR,
        source_version VARCHAR,
        source_auth JSONB,
        source_refresh INTEGER,
        source_headers JSONB,
        source_parameters JSONB,
        source_other JSONB,
        last_date_pull DATE,
        last_file_pushed VARCHAR,
        last_file_pushed_date TIMESTAMP WITH TIME ZONE,
        last_file_pushed_path VARCHAR,
        created_at TIMESTAMP WITH TIME ZONE DEFAULT NOW(),
        updated_at TIMESTAMP WITH TIME ZONE DEFAULT NOW(),
        FOREIGN KEY (source_version_uuid) REFERENCES source_version(source_version_uuid) ON DELETE CASCADE
    );

    CREATE TABLE IF NOT EXISTS transaction (
        trans_uuid UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
        provider_uuid UUID NOT NULL,
        source_version_uuid UUID NOT NULL,
        source_uuid UUID,
        run_number INTEGER NOT NULL DEFAULT 1,
        status VARCHAR(20) NOT NULL DEFAULT 'success',
        created_at_date DATE NOT NULL DEFAULT CURRENT_DATE,
        created_at_date_time TIMESTAMP WITH TIME ZONE DEFAULT NOW(),
        started_at TIMESTAMP WITH TIME ZONE,
        finished_at TIMESTAMP WITH TIME ZONE,
        bronze_file_path VARCHAR,
        log_file_path VARCHAR,
        course_count INTEGER,
        error_message TEXT,
        FOREIGN KEY (provider_uuid) REFERENCES provider(provider_uuid),
        FOREIGN KEY (source_version_uuid) REFERENCES source_version(source_version_uuid),
        FOREIGN KEY (source_uuid) REFERENCES source(source_uuid)
    );

    CREATE TABLE IF NOT EXISTS ql_cred (
        cred_uuid UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
        public_key TEXT NOT NULL,
        private_key TEXT NOT NULL,
        key_algorithm VARCHAR NOT NULL DEFAULT 'RSA',
        key_size INTEGER NOT NULL DEFAULT 4096,
        public_exponent INTEGER DEFAULT 65537,
        key_format VARCHAR DEFAULT 'PEM',
        is_active BOOLEAN NOT NULL DEFAULT TRUE,
        created_at TIMESTAMP WITH TIME ZONE DEFAULT NOW(),
        updated_at TIMESTAMP WITH TIME ZONE DEFAULT NOW()
    );

    -- former 01_add_source_auth.sql / 02_add_source_data.sql
    ALTER TABLE source ADD COLUMN IF NOT EXISTS source_auth JSONB;
    ALTER TABLE source ADD COLUMN IF NOT EXISTS source_id VARCHAR;
    ALTER TABLE source ADD COLUMN IF NOT EXISTS source_refresh INTEGER;
    ALTER TABLE source ADD COLUMN IF NOT EXISTS source_headers JSONB;
    ALTER TABLE source ADD COLUMN IF NOT EXISTS source_parameters JSONB;
    ALTER TABLE source ADD COLUMN IF NOT EXISTS source_other JSONB;

    -- former 03_add_schac_code.sql
    ALTER TABLE provider ADD COLUMN IF NOT EXISTS schac_code VARCHAR;

    -- former 04_extend_transaction.sql: per-run ledger
    ALTER TABLE transaction
        DROP CONSTRAINT IF EXISTS transaction_provider_uuid_source_version_uuid_created_at_da_key;
    ALTER TABLE transaction ADD COLUMN IF NOT EXISTS source_uuid UUID REFERENCES source(source_uuid);
    ALTER TABLE transaction ADD COLUMN IF NOT EXISTS run_number INTEGER NOT NULL DEFAULT 1;
    ALTER TABLE transaction ADD COLUMN IF NOT EXISTS status VARCHAR(20) NOT NULL DEFAULT 'success';
    ALTER TABLE transaction ADD COLUMN IF NOT EXISTS started_at TIMESTAMP WITH TIME ZONE;
    ALTER TABLE transaction ADD COLUMN IF NOT EXISTS finished_at TIMESTAMP WITH TIME ZONE;
    ALTER TABLE transaction ADD COLUMN IF NOT EXISTS bronze_file_path VARCHAR;
    ALTER TABLE transaction ADD COLUMN IF NOT EXISTS log_file_path VARCHAR;
    ALTER TABLE transaction ADD COLUMN IF NOT EXISTS course_count INTEGER;
    ALTER TABLE transaction ADD COLUMN IF NOT EXISTS error_message TEXT;

    -- former 05_add_oauth_credentials.sql
    CREATE TABLE IF NOT EXISTS provider_oauth_cred (
        cred_uuid UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
        provider_uuid UUID NOT NULL,
        token_endpoint VARCHAR NOT NULL,
        client_id VARCHAR NOT NULL,
        client_secret VARCHAR NOT NULL,
        scope VARCHAR,
        created_at TIMESTAMP WITH TIME ZONE DEFAULT NOW(),
        updated_at TIMESTAMP WITH TIME ZONE DEFAULT NOW(),
        FOREIGN KEY (provider_uuid) REFERENCES provider(provider_uuid) ON DELETE CASCADE,
        UNIQUE (provider_uuid, token_endpoint)
    );

    -- former 06_add_manifest_location.sql
    CREATE TABLE IF NOT EXISTS provider_manifest_location (
        location_uuid UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
        provider_uuid UUID NOT NULL,
        location VARCHAR NOT NULL,
        note VARCHAR,
        created_at TIMESTAMP WITH TIME ZONE DEFAULT NOW(),
        FOREIGN KEY (provider_uuid) REFERENCES provider(provider_uuid) ON DELETE CASCADE,
        UNIQUE (provider_uuid, location)
    );

    CREATE INDEX IF NOT EXISTS idx_provider_deqar_id ON provider(deqar_id);
    CREATE INDEX IF NOT EXISTS idx_provider_name_concat ON provider(name_concat);
    CREATE INDEX IF NOT EXISTS idx_source_version_provider_uuid ON source_version(provider_uuid);
    CREATE INDEX IF NOT EXISTS idx_source_source_version_uuid ON source(source_version_uuid);
    CREATE INDEX IF NOT EXISTS idx_source_source_type ON source(source_type);
    CREATE INDEX IF NOT EXISTS idx_transaction_provider_uuid ON transaction(provider_uuid);
    CREATE INDEX IF NOT EXISTS idx_transaction_source_version_uuid ON transaction(source_version_uuid);
    CREATE INDEX IF NOT EXISTS idx_transaction_source_uuid ON transaction(source_uuid);
    CREATE INDEX IF NOT EXISTS idx_transaction_provider_date
        ON transaction(provider_uuid, source_version_uuid, source_uuid, created_at_date DESC);
    CREATE UNIQUE INDEX IF NOT EXISTS uq_transaction_run
        ON transaction (provider_uuid, source_version_uuid, source_uuid, created_at_date, run_number);
    CREATE INDEX IF NOT EXISTS idx_provider_oauth_cred_provider ON provider_oauth_cred(provider_uuid);
    """)


def downgrade() -> None:
    raise NotImplementedError("0001 is the baseline; there is nothing to downgrade to.")
