ALTER TABLE orbigate_tenant_usage
    ADD COLUMN cache_write_tokens NUMERIC NOT NULL DEFAULT 0,
    ADD COLUMN cache_write_eligible BIGINT NOT NULL DEFAULT 0,
    ADD COLUMN cache_write_reported BIGINT NOT NULL DEFAULT 0;
