CREATE TABLE orbigate_tenant_usage (
    day DATE NOT NULL,
    tenant TEXT NOT NULL,
    client TEXT NOT NULL,
    model TEXT NOT NULL,
    currency TEXT NOT NULL,
    requests BIGINT NOT NULL,
    input_reported BIGINT NOT NULL,
    cache_hit_reported BIGINT NOT NULL,
    output_reported BIGINT NOT NULL,
    interrupted BIGINT NOT NULL,
    priced BIGINT NOT NULL,
    input_tokens NUMERIC NOT NULL,
    cache_hit_tokens NUMERIC NOT NULL,
    output_tokens NUMERIC NOT NULL,
    cost_picos NUMERIC NOT NULL,
    PRIMARY KEY (tenant, day, client, model, currency)
);
