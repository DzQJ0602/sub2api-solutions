-- Generic redacted atomic SQL to enable OpenAI cache-creation simulation on selected accounts
-- and enqueue scheduler_outbox refresh events (no container restart required).
--
-- Usage:
--   1. Replace target upstream filter / account IDs and excluded group pattern below.
--   2. Run inside sub2api-postgres:
--        psql -U "$POSTGRES_USER" -d "$POSTGRES_DB" -v ON_ERROR_STOP=1 -f enable_accounts.sql
--   3. Verify Redis 4-point convergence with verify_convergence.py using the returned outbox IDs.

WITH changed AS (
    UPDATE accounts AS a
    SET extra = COALESCE(a.extra, '{}'::jsonb) || '{"openai_simulate_cache_creation": true}'::jsonb,
        updated_at = now()
    WHERE a.platform = 'openai'
      AND a.deleted_at IS NULL
      -- Example filter: replace with your upstream base_url or explicit account IDs (e.g., 1001, 1002)
      AND a.credentials->>'base_url' ILIKE 'https://upstream.example.com%'
      AND COALESCE((a.extra->>'openai_simulate_cache_creation')::boolean, false) = false
      -- Safety guard: exclude any account bound to an excluded group pattern
      AND NOT EXISTS (
          SELECT 1
          FROM account_groups ag
          JOIN groups g ON g.id = ag.group_id
          WHERE ag.account_id = a.id
            AND g.name ILIKE '%excluded-group%'
      )
    RETURNING a.id
)
INSERT INTO scheduler_outbox (event_type, account_id, payload)
SELECT 'account_changed',
       c.id,
       jsonb_build_object(
           'group_ids',
           COALESCE((
               SELECT jsonb_agg(ag.group_id ORDER BY ag.group_id)
               FROM account_groups ag
               WHERE ag.account_id = c.id
           ), '[]'::jsonb)
       )
FROM changed c
ORDER BY c.id
RETURNING id AS outbox_id, account_id, payload;
