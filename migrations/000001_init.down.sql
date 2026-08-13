DROP TABLE IF EXISTS jobs;

DROP TYPE IF EXISTS payload_type;
DROP TYPE IF EXISTS job_status;

-- pgcrypto is intentionally left installed: other objects in the database may
-- depend on it and dropping an extension is not this migration's business.
