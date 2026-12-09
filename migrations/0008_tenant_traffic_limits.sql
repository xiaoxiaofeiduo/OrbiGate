ALTER TABLE orbigate_traffic_leases ADD COLUMN tenant text;

CREATE INDEX orbigate_traffic_lease_tenant_expiry
    ON orbigate_traffic_leases (tenant, expires_at) WHERE tenant IS NOT NULL;

CREATE TABLE orbigate_tenant_traffic_rates (
    tenant text PRIMARY KEY,
    window_second bigint NOT NULL,
    requests bigint NOT NULL
);

CREATE FUNCTION orbigate_admit_traffic(
    p_id uuid, p_client text, p_model text, p_revision bigint,
    p_client_rate bigint, p_client_concurrency bigint,
    p_model_rate bigint, p_model_concurrency bigint, p_lease_seconds integer,
    p_tenant text, p_tenant_rate bigint, p_tenant_concurrency bigint
) RETURNS text LANGUAGE plpgsql AS $$
DECLARE
    admitted_at timestamptz;
    second_bucket bigint;
    active_client bigint;
    active_model bigint;
BEGIN
    -- Admission and renewal lock tenant first, then client.
    IF p_tenant IS NOT NULL THEN
        PERFORM pg_advisory_xact_lock(hashtextextended(p_tenant, 918496946307219059));
    END IF;
    PERFORM pg_advisory_xact_lock(hashtextextended(p_client, 674934485403243117));
    IF p_revision IS DISTINCT FROM (SELECT max(revision) FROM orbigate_config_revisions) THEN
        RETURN 'stale';
    END IF;
    admitted_at := clock_timestamp();
    second_bucket := floor(extract(epoch FROM admitted_at))::bigint;

    IF p_tenant_concurrency IS NOT NULL AND (
        SELECT count(*) FROM orbigate_traffic_leases
        WHERE tenant = p_tenant AND expires_at > admitted_at
    ) >= p_tenant_concurrency THEN
        RETURN 'tenant_concurrency';
    END IF;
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

    IF EXISTS (SELECT 1 FROM orbigate_tenant_traffic_rates WHERE tenant = p_tenant
               AND window_second = second_bucket AND requests >= p_tenant_rate) THEN
        RETURN 'tenant_rate';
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
    IF p_tenant IS NOT NULL THEN
        INSERT INTO orbigate_tenant_traffic_rates AS rate (tenant, window_second, requests)
        VALUES (p_tenant, second_bucket, 1)
        ON CONFLICT (tenant) DO UPDATE SET
            requests = CASE WHEN rate.window_second = second_bucket THEN rate.requests + 1 ELSE 1 END,
            window_second = second_bucket;
    END IF;
    INSERT INTO orbigate_traffic_leases (id, client, model, expires_at, tenant)
    VALUES (p_id, p_client, p_model, admitted_at + make_interval(secs => p_lease_seconds), p_tenant);
    RETURN NULL;
END;
$$;

CREATE OR REPLACE FUNCTION orbigate_admit_traffic(
    p_id uuid, p_client text, p_model text, p_revision bigint,
    p_client_rate bigint, p_client_concurrency bigint,
    p_model_rate bigint, p_model_concurrency bigint, p_lease_seconds integer
) RETURNS text LANGUAGE sql AS $$
    SELECT orbigate_admit_traffic(p_id, p_client, p_model, p_revision,
        p_client_rate, p_client_concurrency, p_model_rate, p_model_concurrency,
        p_lease_seconds, NULL, NULL, NULL)
$$;

CREATE OR REPLACE FUNCTION orbigate_renew_traffic(p_id uuid, p_client text, p_lease_seconds integer)
RETURNS boolean LANGUAGE plpgsql AS $$
DECLARE
    lease_tenant text;
BEGIN
    SELECT tenant INTO lease_tenant FROM orbigate_traffic_leases WHERE id = p_id AND client = p_client;
    IF lease_tenant IS NOT NULL THEN
        PERFORM pg_advisory_xact_lock(hashtextextended(lease_tenant, 918496946307219059));
    END IF;
    PERFORM pg_advisory_xact_lock(hashtextextended(p_client, 674934485403243117));
    -- Expired leases cannot be revived after an admission has excluded them.
    UPDATE orbigate_traffic_leases
    SET expires_at = clock_timestamp() + make_interval(secs => p_lease_seconds)
    WHERE id = p_id AND client = p_client AND expires_at > clock_timestamp();
    RETURN FOUND;
END;
$$;
