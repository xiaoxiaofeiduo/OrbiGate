CREATE INDEX orbigate_traffic_leases_model_expiry ON orbigate_traffic_leases (model, expires_at);
CREATE INDEX orbigate_traffic_rates_model_window ON orbigate_traffic_rates (model, window_second);

CREATE OR REPLACE FUNCTION orbigate_admit_traffic_decision(
    p_id uuid, p_client text, p_model text, p_revision bigint,
    p_client_rate bigint, p_client_concurrency bigint,
    p_model_rate bigint, p_model_concurrency bigint, p_lease_seconds integer,
    p_tenant text, p_tenant_rate bigint, p_tenant_concurrency bigint
) RETURNS TABLE(reason text, counter_value bigint, counter_limit bigint) LANGUAGE plpgsql AS $$
DECLARE
    active_revision bigint;
    tenant_model_limits jsonb;
    global_model_limits jsonb;
    global_rate bigint;
    global_concurrency bigint;
    model_lock bigint := hashtextextended(p_model, 382956758854529122);
    tenant_model_rate bigint;
    tenant_model_concurrency bigint;
    active_tenant bigint;
    active_tenant_model bigint;
    admitted_at timestamptz;
    second_bucket bigint;
    active_client bigint;
    active_model bigint;
    rate_used bigint;
BEGIN
    -- Admission and renewal lock tenant first, then client.
    IF p_tenant IS NOT NULL THEN
        PERFORM pg_advisory_xact_lock(hashtextextended(p_tenant, 918496946307219059));
    END IF;
    PERFORM pg_advisory_xact_lock(hashtextextended(p_client, 674934485403243117));
    SELECT revision, CASE WHEN p_tenant IS NOT NULL THEN
        config->'access'->'tenants'->p_tenant->'model_traffic_limits'->p_model END,
        config->'model_traffic_limits'->p_model
    INTO active_revision, tenant_model_limits, global_model_limits
    FROM orbigate_config_revisions ORDER BY revision DESC LIMIT 1;
    IF p_revision IS DISTINCT FROM active_revision THEN
        RETURN QUERY SELECT 'stale'::text, NULL::bigint, NULL::bigint;
        RETURN;
    END IF;
    tenant_model_rate := (tenant_model_limits->>'requests_per_second')::bigint;
    tenant_model_concurrency := (tenant_model_limits->>'max_concurrent_requests')::bigint;
    global_rate := (global_model_limits->>'requests_per_second')::bigint;
    global_concurrency := (global_model_limits->>'max_concurrent_requests')::bigint;
    -- Uncapped admissions run concurrently while changes to a capped model wait for their leases and rates.
    IF global_rate IS NOT NULL OR global_concurrency IS NOT NULL THEN
        PERFORM pg_advisory_xact_lock(model_lock);
    ELSE
        PERFORM pg_advisory_xact_lock_shared(model_lock);
    END IF;
    IF p_revision IS DISTINCT FROM (SELECT max(revision) FROM orbigate_config_revisions) THEN
        RETURN QUERY SELECT 'stale'::text, NULL::bigint, NULL::bigint;
        RETURN;
    END IF;
    admitted_at := clock_timestamp();
    second_bucket := floor(extract(epoch FROM admitted_at))::bigint;

    IF global_concurrency IS NOT NULL THEN
        SELECT count(*) INTO active_model FROM orbigate_traffic_leases
        WHERE model = p_model AND expires_at > admitted_at;
        IF active_model >= global_concurrency THEN
            RETURN QUERY SELECT 'global_model_concurrency'::text, active_model, global_concurrency;
            RETURN;
        END IF;
    END IF;
    IF p_tenant_concurrency IS NOT NULL OR tenant_model_concurrency IS NOT NULL THEN
        SELECT count(*), count(*) FILTER (WHERE model = p_model)
        INTO active_tenant, active_tenant_model
        FROM orbigate_traffic_leases WHERE tenant = p_tenant AND expires_at > admitted_at;
        IF active_tenant >= p_tenant_concurrency THEN
            RETURN QUERY SELECT 'tenant_concurrency'::text, active_tenant, p_tenant_concurrency;
            RETURN;
        END IF;
        IF active_tenant_model >= tenant_model_concurrency THEN
            RETURN QUERY SELECT 'tenant_model_concurrency'::text, active_tenant_model, tenant_model_concurrency;
            RETURN;
        END IF;
    END IF;
    IF p_client_concurrency IS NOT NULL OR p_model_concurrency IS NOT NULL THEN
        SELECT count(*), count(*) FILTER (WHERE model = p_model)
        INTO active_client, active_model
        FROM orbigate_traffic_leases WHERE client = p_client AND expires_at > admitted_at;
        IF active_client >= p_client_concurrency THEN
            RETURN QUERY SELECT 'concurrency'::text, active_client, p_client_concurrency;
            RETURN;
        END IF;
        IF active_model >= p_model_concurrency THEN
            RETURN QUERY SELECT 'model_concurrency'::text, active_model, p_model_concurrency;
            RETURN;
        END IF;
    END IF;

    IF global_rate IS NOT NULL THEN
        SELECT COALESCE(sum(requests), 0)::bigint INTO rate_used FROM orbigate_traffic_rates
        WHERE model = p_model AND window_second = second_bucket;
        IF rate_used >= global_rate THEN
            RETURN QUERY SELECT 'global_model_rate'::text, rate_used, global_rate;
            RETURN;
        END IF;
    END IF;
    SELECT requests INTO rate_used FROM orbigate_tenant_traffic_rates
    WHERE tenant = p_tenant AND window_second = second_bucket AND requests >= p_tenant_rate;
    IF FOUND THEN
        RETURN QUERY SELECT 'tenant_rate'::text, rate_used, p_tenant_rate;
        RETURN;
    END IF;
    SELECT requests INTO rate_used FROM orbigate_tenant_model_traffic_rates
    WHERE tenant = p_tenant AND model = p_model AND window_second = second_bucket AND requests >= tenant_model_rate;
    IF FOUND THEN
        RETURN QUERY SELECT 'tenant_model_rate'::text, rate_used, tenant_model_rate;
        RETURN;
    END IF;
    SELECT requests INTO rate_used FROM orbigate_traffic_rates
    WHERE client = p_client AND model = '' AND window_second = second_bucket AND requests >= p_client_rate;
    IF FOUND THEN
        RETURN QUERY SELECT 'rate'::text, rate_used, p_client_rate;
        RETURN;
    END IF;
    SELECT requests INTO rate_used FROM orbigate_traffic_rates
    WHERE client = p_client AND model = p_model AND window_second = second_bucket AND requests >= p_model_rate;
    IF FOUND THEN
        RETURN QUERY SELECT 'model_rate'::text, rate_used, p_model_rate;
        RETURN;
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
        INSERT INTO orbigate_tenant_model_traffic_rates AS rate (tenant, model, window_second, requests)
        VALUES (p_tenant, p_model, second_bucket, 1)
        ON CONFLICT (tenant, model) DO UPDATE SET
            requests = CASE WHEN rate.window_second = second_bucket THEN rate.requests + 1 ELSE 1 END,
            window_second = second_bucket;
    END IF;
    INSERT INTO orbigate_traffic_leases (id, client, model, expires_at, tenant)
    VALUES (p_id, p_client, p_model, admitted_at + make_interval(secs => p_lease_seconds), p_tenant);
END;
$$;

CREATE OR REPLACE FUNCTION orbigate_renew_traffic(p_id uuid, p_client text, p_lease_seconds integer)
RETURNS boolean LANGUAGE plpgsql AS $$
DECLARE
    lease_tenant text;
    lease_model text;
BEGIN
    SELECT tenant, model INTO lease_tenant, lease_model
    FROM orbigate_traffic_leases WHERE id = p_id AND client = p_client;
    IF NOT FOUND THEN
        RETURN false;
    END IF;
    IF lease_tenant IS NOT NULL THEN
        PERFORM pg_advisory_xact_lock(hashtextextended(lease_tenant, 918496946307219059));
    END IF;
    PERFORM pg_advisory_xact_lock(hashtextextended(p_client, 674934485403243117));
    -- A global admission must see the renewed lease or reject renewal of an expired lease.
    PERFORM pg_advisory_xact_lock_shared(hashtextextended(lease_model, 382956758854529122));
    UPDATE orbigate_traffic_leases
    SET expires_at = clock_timestamp() + make_interval(secs => p_lease_seconds)
    WHERE id = p_id AND client = p_client AND expires_at > clock_timestamp();
    RETURN FOUND;
END;
$$;
