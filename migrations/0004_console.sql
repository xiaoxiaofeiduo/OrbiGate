CREATE TABLE orbigate_credentials (
    id text PRIMARY KEY,
    name text NOT NULL,
    kind text NOT NULL CHECK (kind IN ('upstream', 'client')),
    ciphertext bytea NOT NULL,
    disabled boolean NOT NULL DEFAULT false
);

CREATE TABLE orbigate_nodes (
    id text PRIMARY KEY,
    revision bigint NOT NULL,
    blocked_revision bigint,
    last_seen timestamptz NOT NULL DEFAULT now()
);
