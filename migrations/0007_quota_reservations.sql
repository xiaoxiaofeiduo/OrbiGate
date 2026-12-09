CREATE TABLE orbigate_quota_reservations (
    request_id text PRIMARY KEY,
    tenant text NOT NULL,
    client text NOT NULL,
    model text NOT NULL,
    currency text NOT NULL,
    day date NOT NULL,
    tokens numeric NOT NULL,
    cost_picos numeric NOT NULL
);

CREATE INDEX orbigate_quota_reservations_scope ON orbigate_quota_reservations (tenant, day);
CREATE INDEX orbigate_quota_reservations_day ON orbigate_quota_reservations (day);

CREATE FUNCTION orbigate_lock_quota(p_tenant text) RETURNS void LANGUAGE sql AS $$
    SELECT pg_advisory_xact_lock(hashtextextended(p_tenant, 124908398210337229));
$$;

CREATE FUNCTION orbigate_quota_status(
    p_tenant text, p_rules jsonb, p_now timestamp, p_tokens numeric DEFAULT NULL, p_cost_picos numeric DEFAULT NULL
) RETURNS TABLE(status jsonb, retry_after bigint) LANGUAGE sql STABLE AS $$
    WITH anchors AS (
        SELECT rules.*, date_trunc(period, p_now) AS start
        FROM jsonb_to_recordset(p_rules) AS rules(
            rule int, period text, clients text[], models text[], tokens numeric, cost_micros numeric,
            currency text, reserve boolean
        )
    ), windows AS (
        SELECT *, start + CASE period WHEN 'day' THEN interval '1 day'
            WHEN 'week' THEN interval '1 week' WHEN 'month' THEN interval '1 month'
            ELSE interval '3 months' END AS finish
        FROM anchors
    ), balances AS (
        SELECT windows.*, used.tokens AS used_tokens, used.cost_picos AS used_cost,
            pending.tokens AS pending_tokens, pending.cost_picos AS pending_cost,
            greatest(1, ceil(extract(epoch FROM finish - p_now)))::bigint AS reset_after
        FROM windows CROSS JOIN LATERAL (
            SELECT COALESCE(sum(input_tokens + output_tokens), 0) AS tokens,
                COALESCE(sum(cost_picos) FILTER (WHERE currency = windows.currency), 0) AS cost_picos
            FROM orbigate_tenant_usage
            WHERE tenant = p_tenant AND day >= start::date AND day < finish::date
                AND (cardinality(windows.clients) = 0 OR client = ANY(windows.clients))
                AND (cardinality(windows.models) = 0 OR model = ANY(windows.models))
        ) AS used CROSS JOIN LATERAL (
            SELECT COALESCE(sum(tokens), 0) AS tokens,
                COALESCE(sum(cost_picos) FILTER (WHERE currency = windows.currency), 0) AS cost_picos
            FROM orbigate_quota_reservations
            WHERE tenant = p_tenant AND day >= start::date AND day < finish::date
                AND (cardinality(windows.clients) = 0 OR client = ANY(windows.clients))
                AND (cardinality(windows.models) = 0 OR model = ANY(windows.models))
        ) AS pending
    ), decisions AS (
        SELECT *, COALESCE(used_tokens + pending_tokens >= tokens, false)
            OR COALESCE(used_cost + pending_cost >= cost_micros * 1000000, false) AS exhausted,
            COALESCE(used_tokens >= tokens, false)
            OR COALESCE(used_cost >= cost_micros * 1000000, false) AS committed_exhausted,
            COALESCE(used_tokens + p_tokens > tokens, false)
            OR COALESCE(used_cost + p_cost_picos > cost_micros * 1000000, false) AS oversized,
            COALESCE(used_tokens + pending_tokens + p_tokens > tokens, false)
            OR COALESCE(used_cost + pending_cost + p_cost_picos > cost_micros * 1000000, false) AS cannot_fit
        FROM balances
    )
    SELECT jsonb_build_object('rule', rule, 'window_start', start::date, 'window_end', finish::date,
        'tokens_used', used_tokens, 'tokens_reserved', pending_tokens,
        'cost_micros_used', CASE WHEN currency IS NOT NULL THEN used_cost / 1000000 END,
        'cost_micros_reserved', CASE WHEN currency IS NOT NULL THEN pending_cost / 1000000 END,
        'exceeded', exhausted, 'retry_after_seconds', reset_after),
        CASE WHEN reserve AND p_tokens IS NOT NULL THEN
            CASE WHEN oversized THEN reset_after WHEN cannot_fit THEN 1 END
        ELSE CASE WHEN committed_exhausted THEN reset_after WHEN exhausted THEN 1 END END
    FROM decisions ORDER BY rule;
$$;

CREATE FUNCTION orbigate_reserve_quota(
    p_request_id text, p_revision bigint, p_tenant text, p_client text, p_model text, p_rules jsonb,
    p_currency text, p_input numeric, p_output numeric, p_input_price numeric, p_output_price numeric
) RETURNS bigint LANGUAGE plpgsql AS $$
DECLARE
    admitted_at timestamp;
    budget_tokens numeric := p_input + p_output;
    budget_cost numeric := p_input * p_input_price + p_output * p_output_price;
    retry bigint;
BEGIN
    PERFORM orbigate_lock_quota(p_tenant);
    IF p_revision IS DISTINCT FROM (SELECT max(revision) FROM orbigate_config_revisions)
        OR EXISTS (SELECT 1 FROM orbigate_request_logs WHERE request_id = p_request_id) THEN
        RETURN -1;
    END IF;
    admitted_at := clock_timestamp() AT TIME ZONE 'UTC';
    SELECT max(retry_after) INTO retry
        FROM orbigate_quota_status(p_tenant, p_rules, admitted_at, budget_tokens, budget_cost);
    IF retry IS NOT NULL THEN
        RETURN retry;
    END IF;
    INSERT INTO orbigate_quota_reservations (request_id, tenant, client, model, currency, day, tokens, cost_picos)
        VALUES (p_request_id, p_tenant, p_client, p_model, p_currency, admitted_at::date, budget_tokens, budget_cost);
    RETURN NULL;
END;
$$;
