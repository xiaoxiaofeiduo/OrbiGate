-- Derive the retry interval and the diagnostic from the same comparisons for each dimension.
CREATE OR REPLACE FUNCTION orbigate_quota_status_with_budget(
    p_tenant text, p_rules jsonb, p_now timestamp, p_tokens numeric, p_cost_picos numeric, p_input numeric, p_output numeric
) RETURNS TABLE(status jsonb, retry_after bigint) LANGUAGE sql STABLE AS $$
    WITH anchors AS (
        SELECT rules.*, date_trunc(period, p_now) AS start
        FROM jsonb_to_recordset(p_rules) AS rules(
            rule int, period text, clients text[], models text[], requests numeric, tokens numeric,
            cost_micros numeric, currency text, reserve boolean, token_category text
        )
    ), windows AS (
        SELECT *, start + CASE period WHEN 'day' THEN interval '1 day'
            WHEN 'week' THEN interval '1 week' WHEN 'month' THEN interval '1 month'
            ELSE interval '3 months' END AS finish
        FROM anchors
    ), balances AS (
        SELECT windows.*, CASE windows.token_category
                WHEN 'input' THEN p_input WHEN 'cached_input' THEN p_input
                WHEN 'output' THEN p_output ELSE p_tokens END AS token_budget,
            used.requests AS used_requests, used.tokens AS used_tokens, used.cost_picos AS used_cost,
            pending.requests AS pending_requests, pending.tokens AS pending_tokens, pending.cost_picos AS pending_cost,
            greatest(1, ceil(extract(epoch FROM finish - p_now)))::bigint AS reset_after
        FROM windows CROSS JOIN LATERAL (
            SELECT COALESCE(sum(usage.requests), 0) AS requests,
                COALESCE(sum(CASE windows.token_category
                    WHEN 'input' THEN input_tokens WHEN 'cached_input' THEN cache_hit_tokens
                    WHEN 'output' THEN output_tokens ELSE input_tokens + output_tokens END), 0) AS tokens,
                COALESCE(sum(cost_picos) FILTER (WHERE currency = windows.currency), 0) AS cost_picos
            FROM orbigate_tenant_usage AS usage
            WHERE tenant = p_tenant AND day >= start::date AND day < finish::date
                AND (cardinality(windows.clients) = 0 OR client = ANY(windows.clients))
                AND (cardinality(windows.models) = 0 OR model = ANY(windows.models))
        ) AS used CROSS JOIN LATERAL (
            -- A settled request can still have unverified Token or cost reserved.
            SELECT count(*) FILTER (WHERE windows.requests IS NOT NULL AND receipt.request_id IS NULL) AS requests,
                COALESCE(sum(CASE windows.token_category
                    WHEN 'input' THEN COALESCE(reservation.input_tokens, reservation.tokens)
                    WHEN 'cached_input' THEN COALESCE(reservation.cache_hit_tokens, reservation.tokens)
                    WHEN 'output' THEN COALESCE(reservation.output_tokens, reservation.tokens)
                    ELSE reservation.tokens END), 0) AS tokens,
                COALESCE(sum(cost_picos) FILTER (WHERE currency = windows.currency), 0) AS cost_picos
            FROM orbigate_quota_reservations AS reservation
            LEFT JOIN orbigate_usage_receipts AS receipt ON windows.requests IS NOT NULL AND receipt.request_id = reservation.request_id
            WHERE reservation.tenant = p_tenant AND reservation.day >= start::date AND reservation.day < finish::date
                AND (reservation.dispatch_by IS NULL OR reservation.dispatch_by > (p_now AT TIME ZONE 'UTC'))
                AND (cardinality(windows.clients) = 0 OR reservation.client = ANY(windows.clients))
                AND (cardinality(windows.models) = 0 OR reservation.model = ANY(windows.models))
        ) AS pending
    ), results AS (
        SELECT balances.*, decision.blocking_dimensions, decision.exhausted, decision.retry
        FROM balances CROSS JOIN LATERAL (
            SELECT jsonb_object_agg(dimension, reason) FILTER (WHERE reason IS NOT NULL) AS blocking_dimensions,
                COALESCE(bool_or(used + pending >= quota_limit), false) AS exhausted,
                max(CASE WHEN reason = 'pending_reservations' THEN 1
                    WHEN reason IS NOT NULL THEN reset_after END) AS retry
            FROM (VALUES
                ('requests', used_requests, pending_requests, requests, NULL, false),
                ('tokens', used_tokens, pending_tokens, tokens, token_budget, reserve AND p_tokens IS NOT NULL),
                ('cost', used_cost, pending_cost, cost_micros * 1000000, p_cost_picos, reserve AND p_tokens IS NOT NULL)
            ) AS metric(dimension, used, pending, quota_limit, requested, checks_budget)
            CROSS JOIN LATERAL (
                SELECT CASE
                    WHEN checks_budget AND requested > quota_limit THEN 'request_budget_exceeds_limit'
                    WHEN CASE WHEN checks_budget THEN used + requested > quota_limit
                        ELSE used >= quota_limit END THEN 'settled_usage'
                    WHEN CASE WHEN checks_budget THEN used + pending + requested > quota_limit
                        ELSE used + pending >= quota_limit END THEN 'pending_reservations'
                END AS reason
            ) AS block
            WHERE quota_limit IS NOT NULL
        ) AS decision
    )
    SELECT jsonb_build_object('rule', rule, 'window_start', start::date, 'window_end', finish::date,
        'requests_used', used_requests, 'requests_reserved', pending_requests,
        'tokens_used', used_tokens, 'tokens_reserved', pending_tokens,
        'cost_micros_used', CASE WHEN currency IS NOT NULL THEN used_cost * 0.000001 END,
        'cost_micros_reserved', CASE WHEN currency IS NOT NULL THEN pending_cost * 0.000001 END,
        'exceeded', exhausted, 'retry_after_seconds', reset_after)
        || CASE WHEN retry IS NULL THEN '{}'::jsonb ELSE jsonb_build_object('balance', jsonb_strip_nulls(jsonb_build_object(
            'window_start', start::date, 'window_end', finish::date, 'blocking_dimensions', blocking_dimensions,
            'requests', CASE WHEN requests IS NOT NULL THEN jsonb_build_object(
                'used', used_requests::text, 'reserved', pending_requests::text, 'requested', '1') END,
            'tokens', CASE WHEN tokens IS NOT NULL THEN jsonb_build_object(
                'used', trim_scale(used_tokens)::text, 'reserved', trim_scale(pending_tokens)::text,
                'requested', CASE WHEN reserve THEN trim_scale(token_budget)::text END) END,
            'cost', CASE WHEN cost_micros IS NOT NULL THEN jsonb_build_object(
                'used', trim_scale(used_cost * 0.000000000001)::text,
                'reserved', trim_scale(pending_cost * 0.000000000001)::text,
                'requested', CASE WHEN reserve THEN trim_scale(p_cost_picos * 0.000000000001)::text END) END
        ))) END,
        retry
    FROM results ORDER BY rule;
$$;
