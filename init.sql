-- init.sql

CREATE TABLE IF NOT EXISTS email_processing_results (
    id          SERIAL PRIMARY KEY,
    message_id  TEXT NOT NULL UNIQUE,
    recipients  TEXT[],
    subject     TEXT,
    body_path   TEXT,
    classification  TEXT,
    summary         TEXT,
    status      TEXT NOT NULL DEFAULT 'pending',
    error       TEXT,
    created_at  TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at  TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
