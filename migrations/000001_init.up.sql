-- gen_random_uuid() ships with PostgreSQL 13+, but requesting pgcrypto keeps
-- the migration portable to older servers and to managed instances that
-- expose the function only through the extension.
CREATE EXTENSION IF NOT EXISTS pgcrypto;

CREATE TYPE job_status AS ENUM (
    'queued', 'processing', 'succeeded', 'failed', 'dead_letter'
);

CREATE TYPE payload_type AS ENUM (
    'text', 'document', 'image', 'video'
);

CREATE TABLE jobs (
    id                UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    idempotency_key   TEXT UNIQUE,
    type              payload_type NOT NULL,
    status            job_status   NOT NULL DEFAULT 'queued',

    -- text payload
    payload_text      TEXT,

    -- file payload
    object_key        TEXT,
    original_filename TEXT,
    content_type      TEXT,
    size_bytes        BIGINT,
    checksum_sha256   TEXT,

    -- processing
    attempts          INT  NOT NULL DEFAULT 0,
    max_attempts      INT  NOT NULL DEFAULT 5,
    last_error        TEXT,
    result            JSONB,

    created_at        TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at        TIMESTAMPTZ NOT NULL DEFAULT now(),
    started_at        TIMESTAMPTZ,
    finished_at       TIMESTAMPTZ,

    CONSTRAINT payload_present CHECK (
        payload_text IS NOT NULL OR object_key IS NOT NULL
    )
);

CREATE INDEX idx_jobs_status_created ON jobs (status, created_at DESC);
CREATE INDEX idx_jobs_created_at     ON jobs (created_at DESC);
