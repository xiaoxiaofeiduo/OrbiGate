CREATE TABLE orbigate_traffic_rates (
    client text NOT NULL,
    model text NOT NULL,
    window_second bigint NOT NULL,
    requests bigint NOT NULL,
    PRIMARY KEY (client, model)
);

CREATE TABLE orbigate_traffic_leases (
    id uuid PRIMARY KEY,
    client text NOT NULL,
    model text NOT NULL,
    expires_at timestamptz NOT NULL
);

CREATE INDEX orbigate_traffic_lease_client_expiry ON orbigate_traffic_leases (client, expires_at);
CREATE INDEX orbigate_traffic_lease_expiry ON orbigate_traffic_leases (expires_at);

CREATE FUNCTION orbigate_admit_traffic(
    p_id uuid, p_client text, p_model text, p_revision bigint,
    p_client_rate bigint, p_client_concurrency bigint,
    p_model_rate bigint, p_model_concurrency bigint, p_lease_seconds integer
) RETURNS text LANGUAGE plpgsql AS $$
DECLARE
    admitted_at timestamptz;
    second_bucket bigint;
    active_client bigint;
    active_model bigint;
BEGIN
    -- Serialize client-wide and per-model decisions across replicas.
    PERFORM pg_advisory_xact_lock(hashtextextended(p_client, 674934485403243117));
    IF p_revision IS DISTINCT FROM (SELECT max(revision) FROM orbigate_config_revisions) THEN
        RETURN 'stale';
    END IF;
    admitted_at := clock_timestamp();
    second_bucket := floor(extract(epoch FROM admitted_at))::bigint;
    IF p_client_concurrency IS NOT NULL OR p_model_concurrency IS NOT NULL THEN
        SELECT count(*), count(*) FILTER (WHERE model = p_model)
        INTO active_client, active_model
        FROM orbigate_traffic_leases WHERE client = p_client AND expires_at > admitted_at;
        IF active_client >= p_client_concurrency THEN
            RETURN 'concurrency';
        END IF;
        IF active_model >= p_model_concurrency THEN
            RETURN 'model_concurrency';
        END IF;
    END IF;

    IF EXISTS (SELECT 1 FROM orbigate_traffic_rates WHERE client = p_client AND model = ''
               AND window_second = second_bucket AND requests >= p_client_rate) THEN
        RETURN 'rate';
    END IF;
    IF EXISTS (SELECT 1 FROM orbigate_traffic_rates WHERE client = p_client AND model = p_model
               AND window_second = second_bucket AND requests >= p_model_rate) THEN
        RETURN 'model_rate';
    END IF;

    INSERT INTO orbigate_traffic_rates AS rate (client, model, window_second, requests)
    VALUES (p_client, '', second_bucket, 1), (p_client, p_model, second_bucket, 1)
    ON CONFLICT (client, model) DO UPDATE SET
        requests = CASE WHEN rate.window_second = second_bucket THEN rate.requests + 1 ELSE 1 END,
        window_second = second_bucket;
    INSERT INTO orbigate_traffic_leases (id, client, model, expires_at)
    VALUES (p_id, p_client, p_model, admitted_at + make_interval(secs => p_lease_seconds));
    RETURN NULL;
END;
$$;

CREATE FUNCTION orbigate_renew_traffic(p_id uuid, p_client text, p_lease_seconds integer)
RETURNS boolean LANGUAGE plpgsql AS $$
BEGIN
    -- A lease cannot become visible again after another admission stops counting it.
    PERFORM pg_advisory_xact_lock(hashtextextended(p_client, 674934485403243117));
    UPDATE orbigate_traffic_leases
    SET expires_at = clock_timestamp() + make_interval(secs => p_lease_seconds)
    WHERE id = p_id AND client = p_client AND expires_at > clock_timestamp();
    RETURN FOUND;
END;
$$;
