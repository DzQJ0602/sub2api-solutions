-- Generic redacted audit SQL for verifying live usage_logs billing after enabling simulation.
-- Replace account IDs (1001, 1002) and window timestamp before running in sub2api-postgres.

-- 1. Per-account health summary (expected: ttl_nz = 0, zero_cost_anom = 0, unsimulated_gt_keep = 0)
SELECT account_id,
       count(*) AS total_rows,
       count(*) FILTER (WHERE cache_creation_tokens > 0) AS simulated_rows,
       count(*) FILTER (WHERE cache_creation_tokens = 0 AND input_tokens > 3) AS unsimulated_gt_keep,
       count(*) FILTER (WHERE cache_creation_5m_tokens <> 0 OR cache_creation_1h_tokens <> 0) AS ttl_nz,
       count(*) FILTER (WHERE cache_creation_tokens > 0 AND cache_creation_cost <= 0) AS zero_cost_anom
FROM usage_logs
WHERE account_id IN (1001, 1002)
  AND created_at > now() - interval '1 hour'
GROUP BY account_id
ORDER BY account_id;

-- 2. Recent row-level unit price check (compare unit_cc_usd against 1.25x model input price)
SELECT id,
       account_id,
       group_id,
       model,
       input_tokens,
       output_tokens,
       cache_creation_tokens,
       cache_read_tokens,
       cache_creation_5m_tokens,
       cache_creation_1h_tokens,
       ROUND((cache_creation_cost / NULLIF(cache_creation_tokens, 0))::numeric, 10) AS unit_cc_usd,
       total_cost,
       actual_cost,
       rate_multiplier,
       created_at AT TIME ZONE 'UTC' AS created_utc
FROM usage_logs
WHERE account_id IN (1001, 1002)
  AND created_at > now() - interval '1 hour'
  AND cache_creation_tokens > 0
ORDER BY id DESC
LIMIT 20;
