ALTER TABLE orbigate_upstream_leases ADD COLUMN provider_model text;

CREATE INDEX orbigate_upstream_leases_provider_model
    ON orbigate_upstream_leases (upstream, provider_model, expires_at) WHERE provider_model IS NOT NULL;

CREATE TABLE orbigate_upstream_model_rates (
    upstream text NOT NULL,
    provider_model text NOT NULL,
    window_second bigint NOT NULL,
    requests bigint NOT NULL,
    PRIMARY KEY (upstream, provider_model)
);

CREATE FUNCTION orbigate_admit_upstream_scoped(
    p_id uuid, p_upstream text, p_revision bigint, p_max_concurrent bigint,
    p_requests_per_second bigint, p_lease_seconds integer, p_provider_model text,
    p_model_max_concurrent bigint, p_model_requests_per_second bigint,
    p_retry_after boolean, p_retry_after_by_model boolean
) RETURNS TABLE (denied text, remaining_seconds bigint) LANGUAGE plpgsql AS $$
DECLARE
    admitted_at timestamptz;
    second_bucket bigint;
    retry_until timestamptz;
BEGIN
    PERFORM pg_advisory_xact_lock(hashtextextended(p_upstream, 1477612595424279281));
    IF p_revision IS DISTINCT FROM (SELECT max(revision) FROM orbigate_config_revisions) THEN
        RETURN QUERY SELECT 'stale'::text, NULL::bigint;
        RETURN;
    END IF;
    admitted_at := clock_timestamp();
    second_bucket := floor(extract(epoch FROM admitted_at))::bigint;
    IF p_retry_after THEN
        SELECT greatest(
            (SELECT retry_at FROM orbigate_upstream_rates WHERE upstream = p_upstream),
            (SELECT retry_at FROM orbigate_upstream_model_cooldowns
             WHERE p_retry_after_by_model AND upstream = p_upstream AND provider_model = p_provider_model)
        ) INTO retry_until;
        IF retry_until > admitted_at THEN
            RETURN QUERY SELECT 'cooldown'::text, ceil(extract(epoch FROM retry_until - admitted_at))::bigint;
            RETURN;
        END IF;
    END IF;
    IF p_max_concurrent IS NOT NULL AND (
        SELECT count(*) FROM orbigate_upstream_leases WHERE upstream = p_upstream AND expires_at > admitted_at
    ) >= p_max_concurrent THEN
        RETURN QUERY SELECT 'concurrency'::text, NULL::bigint;
        RETURN;
    END IF;
    IF p_model_max_concurrent IS NOT NULL AND (
        SELECT count(*) FROM orbigate_upstream_leases
        WHERE upstream = p_upstream AND provider_model = p_provider_model AND expires_at > admitted_at
    ) >= p_model_max_concurrent THEN
        RETURN QUERY SELECT 'model_concurrency'::text, NULL::bigint;
        RETURN;
    END IF;
    IF EXISTS (SELECT 1 FROM orbigate_upstream_rates WHERE upstream = p_upstream
               AND window_second = second_bucket AND requests >= p_requests_per_second) THEN
        RETURN QUERY SELECT 'rate'::text, NULL::bigint;
        RETURN;
    END IF;
    IF EXISTS (SELECT 1 FROM orbigate_upstream_model_rates WHERE upstream = p_upstream
               AND provider_model = p_provider_model AND window_second = second_bucket
               AND requests >= p_model_requests_per_second) THEN
        RETURN QUERY SELECT 'model_rate'::text, NULL::bigint;
        RETURN;
    END IF;

    INSERT INTO orbigate_upstream_rates AS rate (upstream, window_second, requests)
    VALUES (p_upstream, second_bucket, 1)
    ON CONFLICT (upstream) DO UPDATE SET
        requests = CASE WHEN rate.window_second = second_bucket THEN rate.requests + 1 ELSE 1 END,
        window_second = second_bucket;
    IF p_provider_model IS NOT NULL THEN
        INSERT INTO orbigate_upstream_model_rates AS rate (upstream, provider_model, window_second, requests)
        VALUES (p_upstream, p_provider_model, second_bucket, 1)
        ON CONFLICT (upstream, provider_model) DO UPDATE SET
            requests = CASE WHEN rate.window_second = second_bucket THEN rate.requests + 1 ELSE 1 END,
            window_second = second_bucket;
    END IF;
    INSERT INTO orbigate_upstream_leases (id, upstream, provider_model, expires_at)
    VALUES (p_id, p_upstream, p_provider_model, admitted_at + make_interval(secs => p_lease_seconds));
    RETURN QUERY SELECT NULL::text, NULL::bigint;
END;
$$;

-- Older nodes retain their instance-level admission during a rolling upgrade.
CREATE OR REPLACE FUNCTION orbigate_admit_upstream(
    p_id uuid, p_upstream text, p_revision bigint, p_max_concurrent bigint,
    p_requests_per_second bigint, p_lease_seconds integer
) RETURNS text LANGUAGE sql AS $$
    SELECT denied FROM orbigate_admit_upstream_scoped(p_id, p_upstream, p_revision, p_max_concurrent,
        p_requests_per_second, p_lease_seconds, NULL, NULL, NULL, false, false);
$$;
