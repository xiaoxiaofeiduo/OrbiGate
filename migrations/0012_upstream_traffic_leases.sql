CREATE TABLE orbigate_upstream_leases (
    id uuid PRIMARY KEY,
    upstream text NOT NULL,
    expires_at timestamptz NOT NULL
);

CREATE INDEX orbigate_upstream_leases_scope ON orbigate_upstream_leases (upstream, expires_at);
CREATE INDEX orbigate_upstream_leases_expiration ON orbigate_upstream_leases (expires_at);

CREATE FUNCTION orbigate_admit_upstream(
    p_id uuid, p_upstream text, p_revision bigint, p_max_concurrent bigint, p_lease_seconds integer
) RETURNS text LANGUAGE plpgsql AS $$
DECLARE
    admitted_at timestamptz;
BEGIN
    PERFORM pg_advisory_xact_lock(hashtextextended(p_upstream, 1477612595424279281));
    IF p_revision IS DISTINCT FROM (SELECT max(revision) FROM orbigate_config_revisions) THEN
        RETURN 'stale';
    END IF;
    admitted_at := clock_timestamp();
    IF p_max_concurrent IS NOT NULL AND (
        SELECT count(*) FROM orbigate_upstream_leases WHERE upstream = p_upstream AND expires_at > admitted_at
    ) >= p_max_concurrent THEN
        RETURN 'concurrency';
    END IF;
    INSERT INTO orbigate_upstream_leases (id, upstream, expires_at)
    VALUES (p_id, p_upstream, admitted_at + make_interval(secs => p_lease_seconds));
    RETURN NULL;
END;
$$;

CREATE FUNCTION orbigate_renew_upstream(p_id uuid, p_upstream text, p_lease_seconds integer)
RETURNS boolean LANGUAGE plpgsql AS $$
DECLARE
    renewed_at timestamptz;
BEGIN
    PERFORM pg_advisory_xact_lock(hashtextextended(p_upstream, 1477612595424279281));
    renewed_at := clock_timestamp();
    UPDATE orbigate_upstream_leases SET expires_at = renewed_at + make_interval(secs => p_lease_seconds)
    WHERE id = p_id AND upstream = p_upstream AND expires_at > renewed_at;
    RETURN FOUND;
END;
$$;
