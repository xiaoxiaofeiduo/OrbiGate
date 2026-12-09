CREATE TABLE IF NOT EXISTS orbigate_config_revisions (
    revision BIGINT PRIMARY KEY CHECK (revision > 0),
    activated_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    activated_by TEXT NOT NULL,
    config JSONB NOT NULL
);

CREATE TABLE IF NOT EXISTS orbigate_request_logs (
    request_id TEXT PRIMARY KEY,
    recorded_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    record JSONB NOT NULL
);

CREATE INDEX IF NOT EXISTS orbigate_request_logs_recorded_at_idx
    ON orbigate_request_logs (recorded_at DESC, request_id DESC);

CREATE TABLE IF NOT EXISTS orbigate_http_exchanges (
    request_id TEXT PRIMARY KEY,
    manifest JSONB NOT NULL
);

CREATE TABLE IF NOT EXISTS orbigate_http_bodies (
    request_id TEXT NOT NULL REFERENCES orbigate_http_exchanges (request_id) ON DELETE CASCADE,
    leg TEXT NOT NULL,
    chunk_number BIGINT NOT NULL,
    bytes BYTEA NOT NULL,
    PRIMARY KEY (request_id, leg, chunk_number)
);
