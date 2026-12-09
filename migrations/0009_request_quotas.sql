CREATE OR REPLACE FUNCTION orbigate_quota_status(
    p_tenant text, p_rules jsonb, p_now timestamp, p_tokens numeric DEFAULT NULL, p_cost_picos numeric DEFAULT NULL
) RETURNS TABLE(status jsonb, retry_after bigint) LANGUAGE sql STABLE AS $$
    WITH anchors AS (
        SELECT rules.*, date_trunc(period, p_now) AS start
        FROM jsonb_to_recordset(p_rules) AS rules(
            rule int, period text, clients text[], models text[], requests numeric, tokens numeric,
            cost_micros numeric, currency text, reserve boolean
        )
    ), windows AS (
        SELECT *, start + CASE period WHEN 'day' THEN interval '1 day'
            WHEN 'week' THEN interval '1 week' WHEN 'month' THEN interval '1 month'
            ELSE interval '3 months' END AS finish
        FROM anchors
    ), balances AS (
        SELECT windows.*, used.requests AS used_requests, used.tokens AS used_tokens, used.cost_picos AS used_cost,
            pending.requests AS pending_requests, pending.tokens AS pending_tokens, pending.cost_picos AS pending_cost,
            greatest(1, ceil(extract(epoch FROM finish - p_now)))::bigint AS reset_after
        FROM windows CROSS JOIN LATERAL (
            SELECT COALESCE(sum(usage.requests), 0) AS requests,
                COALESCE(sum(input_tokens + output_tokens), 0) AS tokens,
                COALESCE(sum(cost_picos) FILTER (WHERE currency = windows.currency), 0) AS cost_picos
            FROM orbigate_tenant_usage AS usage
            WHERE tenant = p_tenant AND day >= start::date AND day < finish::date
                AND (cardinality(windows.clients) = 0 OR client = ANY(windows.clients))
                AND (cardinality(windows.models) = 0 OR model = ANY(windows.models))
        ) AS used CROSS JOIN LATERAL (
            -- A settled request can still have unverified Token or cost reserved.
            SELECT count(*) FILTER (WHERE windows.requests IS NOT NULL AND receipt.request_id IS NULL) AS requests,
                COALESCE(sum(tokens), 0) AS tokens,
                COALESCE(sum(cost_picos) FILTER (WHERE currency = windows.currency), 0) AS cost_picos
            FROM orbigate_quota_reservations AS reservation
            LEFT JOIN orbigate_usage_receipts AS receipt ON windows.requests IS NOT NULL AND receipt.request_id = reservation.request_id
            WHERE reservation.tenant = p_tenant AND reservation.day >= start::date AND reservation.day < finish::date
                AND (cardinality(windows.clients) = 0 OR reservation.client = ANY(windows.clients))
                AND (cardinality(windows.models) = 0 OR reservation.model = ANY(windows.models))
        ) AS pending
    ), decisions AS (
        SELECT *, COALESCE(used_requests + pending_requests >= requests, false)
            OR COALESCE(used_tokens + pending_tokens >= tokens, false)
            OR COALESCE(used_cost + pending_cost >= cost_micros * 1000000, false) AS exhausted,
            COALESCE(used_requests >= requests, false)
            OR COALESCE(used_tokens >= tokens, false)
            OR COALESCE(used_cost >= cost_micros * 1000000, false) AS committed_exhausted,
            COALESCE(used_requests >= requests, false)
            OR COALESCE(used_tokens + p_tokens > tokens, false)
            OR COALESCE(used_cost + p_cost_picos > cost_micros * 1000000, false) AS oversized,
            COALESCE(used_requests + pending_requests >= requests, false)
            OR COALESCE(used_tokens + pending_tokens + p_tokens > tokens, false)
            OR COALESCE(used_cost + pending_cost + p_cost_picos > cost_micros * 1000000, false) AS cannot_fit
        FROM balances
    )
    SELECT jsonb_build_object('rule', rule, 'window_start', start::date, 'window_end', finish::date,
        'requests_used', used_requests, 'requests_reserved', pending_requests,
        'tokens_used', used_tokens, 'tokens_reserved', pending_tokens,
        'cost_micros_used', CASE WHEN currency IS NOT NULL THEN used_cost / 1000000 END,
        'cost_micros_reserved', CASE WHEN currency IS NOT NULL THEN pending_cost / 1000000 END,
        'exceeded', exhausted, 'retry_after_seconds', reset_after),
        CASE WHEN reserve AND p_tokens IS NOT NULL THEN
            CASE WHEN oversized THEN reset_after WHEN cannot_fit THEN 1 END
        ELSE CASE WHEN committed_exhausted THEN reset_after WHEN exhausted THEN 1 END END
    FROM decisions ORDER BY rule;
$$;
