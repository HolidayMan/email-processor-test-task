CREATE TABLE IF NOT EXISTS email_processing_results (
    id BIGSERIAL PRIMARY KEY,
    source_topic TEXT NOT NULL,
    source_partition INTEGER NOT NULL,
    source_offset BIGINT NOT NULL,
    recipients TEXT[],
    subject TEXT,
    body_path TEXT,
    classification TEXT,
    summary TEXT,
    status TEXT NOT NULL CHECK (status IN ('pending_publish', 'completed', 'failed')),
    error TEXT,
    processed_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    UNIQUE (source_topic, source_partition, source_offset)
);
