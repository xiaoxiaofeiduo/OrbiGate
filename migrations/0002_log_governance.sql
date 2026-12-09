ALTER TABLE orbigate_http_exchanges
    ADD COLUMN recorded_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    ADD COLUMN bodies_expired_at TIMESTAMPTZ;

ALTER TABLE orbigate_http_exchanges ALTER COLUMN recorded_at SET DEFAULT clock_timestamp();

UPDATE orbigate_http_exchanges AS exchange
SET recorded_at = log.recorded_at
FROM orbigate_request_logs AS log
WHERE exchange.request_id = log.request_id;

CREATE INDEX orbigate_request_logs_client_recorded_at_idx
    ON orbigate_request_logs ((record->>'client'), recorded_at DESC, request_id DESC);

CREATE INDEX orbigate_http_exchanges_recorded_at_idx
    ON orbigate_http_exchanges (recorded_at, request_id);

CREATE INDEX orbigate_http_exchanges_active_bodies_idx
    ON orbigate_http_exchanges (recorded_at, request_id)
    WHERE bodies_expired_at IS NULL;
