CREATE TABLE orbigate_upstream_model_cooldowns (
    upstream text NOT NULL,
    provider_model text NOT NULL,
    retry_at timestamptz NOT NULL,
    PRIMARY KEY (upstream, provider_model)
);

CREATE INDEX orbigate_upstream_model_cooldowns_expiry ON orbigate_upstream_model_cooldowns (retry_at);

CREATE FUNCTION orbigate_defer_upstream_model(p_upstream text, p_provider_model text, p_delay_ms bigint)
RETURNS void LANGUAGE plpgsql AS $$
BEGIN
    PERFORM pg_advisory_xact_lock(hashtextextended(p_upstream, 1477612595424279281));
    INSERT INTO orbigate_upstream_model_cooldowns AS cooldown (upstream, provider_model, retry_at)
    VALUES (p_upstream, p_provider_model, clock_timestamp() + p_delay_ms * interval '1 millisecond')
    ON CONFLICT (upstream, provider_model) DO UPDATE
    SET retry_at = greatest(cooldown.retry_at, EXCLUDED.retry_at);
END;
$$;

CREATE FUNCTION orbigate_admit_upstream_after_model_cooldown(
    p_id uuid, p_upstream text, p_revision bigint, p_max_concurrent bigint,
    p_requests_per_second bigint, p_lease_seconds integer, p_provider_model text
) RETURNS TABLE (denied text, remaining_seconds bigint) LANGUAGE plpgsql AS $$
DECLARE
    retry_at timestamptz;
    checked_at timestamptz;
BEGIN
    PERFORM pg_advisory_xact_lock(hashtextextended(p_upstream, 1477612595424279281));
    IF p_revision IS DISTINCT FROM (SELECT max(revision) FROM orbigate_config_revisions) THEN
        RETURN QUERY SELECT 'stale'::text, NULL::bigint;
        RETURN;
    END IF;
    checked_at := clock_timestamp();
    SELECT greatest(
        (SELECT rates.retry_at FROM orbigate_upstream_rates AS rates WHERE rates.upstream = p_upstream),
        (SELECT cooldown.retry_at FROM orbigate_upstream_model_cooldowns AS cooldown
            WHERE cooldown.upstream = p_upstream AND cooldown.provider_model = p_provider_model)
    ) INTO retry_at;
    IF retry_at > checked_at THEN
        RETURN QUERY SELECT 'cooldown'::text, ceil(extract(epoch FROM retry_at - checked_at))::bigint;
        RETURN;
    END IF;
    RETURN QUERY SELECT orbigate_admit_upstream(
        p_id, p_upstream, p_revision, p_max_concurrent, p_requests_per_second, p_lease_seconds
    ), NULL::bigint;
END;
$$;
