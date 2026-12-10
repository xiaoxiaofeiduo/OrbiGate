CREATE FUNCTION orbigate_quota_denial(
    p_tenant text, p_rules jsonb, p_now timestamp,
    p_tokens numeric DEFAULT NULL, p_cost_picos numeric DEFAULT NULL,
    p_input numeric DEFAULT NULL, p_output numeric DEFAULT NULL
) RETURNS jsonb LANGUAGE sql STABLE AS $$
    SELECT CASE WHEN max(retry_after) IS NOT NULL THEN jsonb_build_object(
        'retry_after_seconds', max(retry_after),
        'rules', jsonb_agg(jsonb_build_object(
            'rule', (status->>'rule')::int, 'retry_after_seconds', retry_after
        ) ORDER BY (status->>'rule')::int)
    ) END
    FROM orbigate_quota_status_with_budget(p_tenant, p_rules, p_now, p_tokens, p_cost_picos, p_input, p_output)
    WHERE retry_after IS NOT NULL;
$$;

CREATE FUNCTION orbigate_reserve_quota_decision(
    p_request_id text, p_revision bigint, p_tenant text, p_client text, p_model text, p_rules jsonb,
    p_currency text, p_input numeric, p_output numeric, p_input_price numeric, p_output_price numeric
) RETURNS jsonb LANGUAGE plpgsql AS $$
DECLARE
    admitted_at timestamp;
    budget_tokens numeric := p_input + p_output;
    budget_cost numeric := p_input * p_input_price + p_output * p_output_price;
    budget_cached numeric := CASE WHEN EXISTS (
        SELECT 1 FROM jsonb_array_elements(p_rules) AS rule WHERE rule->>'token_category' = 'cached_input'
    ) THEN p_input ELSE 0 END;
    denial jsonb;
BEGIN
    PERFORM orbigate_lock_quota(p_tenant);
    IF p_revision IS DISTINCT FROM (SELECT max(revision) FROM orbigate_config_revisions)
        OR EXISTS (SELECT 1 FROM orbigate_request_logs WHERE request_id = p_request_id) THEN
        RETURN 'false'::jsonb;
    END IF;
    admitted_at := clock_timestamp() AT TIME ZONE 'UTC';
    denial := orbigate_quota_denial(p_tenant, p_rules, admitted_at, budget_tokens, budget_cost, p_input, p_output);
    IF denial IS NOT NULL THEN
        RETURN denial;
    END IF;
    INSERT INTO orbigate_quota_reservations (
        request_id, tenant, client, model, currency, day, tokens, cost_picos, input_tokens, cache_hit_tokens,
        output_tokens, dispatch_by
    ) VALUES (
        p_request_id, p_tenant, p_client, p_model, p_currency, admitted_at::date, budget_tokens, budget_cost,
        p_input, budget_cached, p_output, clock_timestamp() + interval '30 seconds'
    );
    RETURN NULL;
END;
$$;

-- Older nodes still read only the retry interval.
CREATE OR REPLACE FUNCTION orbigate_reserve_quota_before_dispatch(
    p_request_id text, p_revision bigint, p_tenant text, p_client text, p_model text, p_rules jsonb,
    p_currency text, p_input numeric, p_output numeric, p_input_price numeric, p_output_price numeric
) RETURNS bigint LANGUAGE plpgsql AS $$
DECLARE
    denial jsonb;
BEGIN
    denial := orbigate_reserve_quota_decision(
        p_request_id, p_revision, p_tenant, p_client, p_model, p_rules,
        p_currency, p_input, p_output, p_input_price, p_output_price
    );
    RETURN CASE WHEN denial = 'false'::jsonb THEN -1
        ELSE (denial->>'retry_after_seconds')::bigint END;
END;
$$;
