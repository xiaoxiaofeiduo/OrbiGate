CREATE TABLE orbigate_upstream_rates (
    upstream text PRIMARY KEY,
    window_second bigint NOT NULL,
    requests bigint NOT NULL
);

CREATE FUNCTION orbigate_admit_upstream(
    p_id uuid, p_upstream text, p_revision bigint, p_max_concurrent bigint,
    p_requests_per_second bigint, p_lease_seconds integer
) RETURNS text LANGUAGE plpgsql AS $$
DECLARE
    admitted_at timestamptz;
    second_bucket bigint;
BEGIN
    PERFORM pg_advisory_xact_lock(hashtextextended(p_upstream, 1477612595424279281));
    IF p_revision IS DISTINCT FROM (SELECT max(revision) FROM orbigate_config_revisions) THEN
        RETURN 'stale';
    END IF;
    admitted_at := clock_timestamp();
    second_bucket := floor(extract(epoch FROM admitted_at))::bigint;
    IF p_max_concurrent IS NOT NULL AND (
        SELECT count(*) FROM orbigate_upstream_leases WHERE upstream = p_upstream AND expires_at > admitted_at
    ) >= p_max_concurrent THEN
        RETURN 'concurrency';
    END IF;
    IF EXISTS (SELECT 1 FROM orbigate_upstream_rates WHERE upstream = p_upstream
               AND window_second = second_bucket AND requests >= p_requests_per_second) THEN
        RETURN 'rate';
    END IF;

    INSERT INTO orbigate_upstream_rates AS rate (upstream, window_second, requests)
    VALUES (p_upstream, second_bucket, 1)
    ON CONFLICT (upstream) DO UPDATE SET
        requests = CASE WHEN rate.window_second = second_bucket THEN rate.requests + 1 ELSE 1 END,
        window_second = second_bucket;
    INSERT INTO orbigate_upstream_leases (id, upstream, expires_at)
    VALUES (p_id, p_upstream, admitted_at + make_interval(secs => p_lease_seconds));
    RETURN NULL;
END;
$$;

CREATE OR REPLACE FUNCTION orbigate_admit_upstream(
    p_id uuid, p_upstream text, p_revision bigint, p_max_concurrent bigint, p_lease_seconds integer
) RETURNS text LANGUAGE sql AS $$
    SELECT orbigate_admit_upstream(p_id, p_upstream, p_revision, p_max_concurrent, NULL::bigint, p_lease_seconds);
$$;
