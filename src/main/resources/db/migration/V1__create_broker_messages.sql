CREATE TABLE broker_messages
(
    id             UUID PRIMARY KEY,
    topic          TEXT        NOT NULL,
    payload        JSONB       NOT NULL,
    status         TEXT        NOT NULL,
    created_at     TIMESTAMP   NOT NULL,
    available_at   TIMESTAMP   NOT NULL,
    locked_at      TIMESTAMP,
    locked_by      TEXT,
    retry_count    INT         NOT NULL DEFAULT 0,
    max_retries    INT         NOT NULL DEFAULT 3,
    correlation_id UUID,
    reply_to       TEXT,
    error          TEXT
);

CREATE INDEX idx_messages_status_topic_available
    ON broker_messages (status, topic, available_at);

CREATE INDEX idx_messages_locked_at
    ON broker_messages (locked_at);

CREATE INDEX idx_messages_correlation
    ON broker_messages (correlation_id);
