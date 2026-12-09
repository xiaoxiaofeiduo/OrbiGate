CREATE TABLE orbigate_usage_receipts (
    request_id text PRIMARY KEY
);

INSERT INTO orbigate_usage_receipts (request_id)
SELECT request_id FROM orbigate_request_logs
WHERE record->>'tenant' IS NOT NULL AND record->>'client' IS NOT NULL
  AND record->>'model' IS NOT NULL
  AND CASE WHEN jsonb_typeof(record->'upstream_attempts') = 'array'
      THEN jsonb_array_length(record->'upstream_attempts') ELSE 0 END > 0
ON CONFLICT DO NOTHING;

CREATE TABLE orbigate_operators (
    id text PRIMARY KEY,
    name text NOT NULL UNIQUE,
    digest bytea NOT NULL UNIQUE,
    role text NOT NULL CHECK (role IN ('viewer', 'editor', 'archive', 'credentials')),
    disabled boolean NOT NULL DEFAULT false
);

CREATE TABLE orbigate_admin_audit (
    id text PRIMARY KEY,
    occurred_at timestamptz NOT NULL DEFAULT now(),
    actor text NOT NULL,
    action text NOT NULL,
    subject text,
    status integer
);

CREATE INDEX orbigate_admin_audit_time ON orbigate_admin_audit (occurred_at DESC);
