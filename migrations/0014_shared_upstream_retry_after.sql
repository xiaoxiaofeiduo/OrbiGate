ALTER TABLE orbigate_upstream_rates ADD COLUMN retry_at timestamptz;

CREATE FUNCTION orbigate_defer_upstream(p_upstream text, p_delay_ms bigint)
RETURNS void LANGUAGE plpgsql AS $$
DECLARE
    observed_at timestamptz;
BEGIN
    PERFORM pg_advisory_xact_lock(hashtextextended(p_upstream, 1477612595424279281));
    observed_at := clock_timestamp();
    INSERT INTO orbigate_upstream_rates AS rate (upstream, window_second, requests, retry_at)
    VALUES (p_upstream, floor(extract(epoch FROM observed_at))::bigint, 0,
            observed_at + p_delay_ms * interval '1 millisecond')
    ON CONFLICT (upstream) DO UPDATE
    SET retry_at = greatest(rate.retry_at, EXCLUDED.retry_at);
END;
$$;

CREATE FUNCTION orbigate_admit_upstream_after_cooldown(
    p_id uuid, p_upstream text, p_revision bigint, p_max_concurrent bigint,
    p_requests_per_second bigint, p_lease_seconds integer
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
    SELECT rate.retry_at INTO retry_at FROM orbigate_upstream_rates AS rate WHERE upstream = p_upstream;
    IF retry_at > checked_at THEN
        RETURN QUERY SELECT 'cooldown'::text, ceil(extract(epoch FROM retry_at - checked_at))::bigint;
        RETURN;
    END IF;
    RETURN QUERY SELECT orbigate_admit_upstream(
        p_id, p_upstream, p_revision, p_max_concurrent, p_requests_per_second, p_lease_seconds
    ), NULL::bigint;
END;
$$;
