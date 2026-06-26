CREATE TYPE queue_status AS ENUM (
    'new',
    'processing',
    'processed',
    'failed'
);

CREATE TABLE queue (
    id BIGSERIAL PRIMARY KEY,

    message_uuid UUID NOT NULL UNIQUE,

    message_payload JSONB NOT NULL,

    status queue_status NOT NULL DEFAULT 'new',

    topic VARCHAR(100) NOT NULL,

    priority SMALLINT NOT NULL DEFAULT 2
        CHECK (priority IN (1, 2, 3)),
        -- 3 = High
        -- 2 = Medium
        -- 1 = Low

    retry_count INTEGER NOT NULL DEFAULT 0
        CHECK (retry_count >= 0),

    worker_id VARCHAR(100),

    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),

    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX idx_queue_dequeue
ON queue (
    topic,
    status,
    priority DESC,
    created_at ASC
);


CREATE OR REPLACE FUNCTION update_updated_at()
RETURNS TRIGGER AS $$
BEGIN
    NEW.updated_at = NOW();
    RETURN NEW;
END;
$$ LANGUAGE plpgsql;

CREATE TRIGGER trg_queue_updated_at
BEFORE UPDATE ON queue
FOR EACH ROW
EXECUTE FUNCTION update_updated_at();


CREATE TABLE processed_queue (
    LIKE queue INCLUDING ALL
);

CREATE TABLE failed_queue (
    LIKE queue INCLUDING ALL
);