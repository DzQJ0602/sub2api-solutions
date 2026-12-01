-- Generic redacted instant rollback SQL: disables openai_simulate_cache_creation
-- on target accounts atomically via scheduler_outbox (~1s convergence, no restart).
--
-- Usage:
--   1. Replace (1001, 1002) with the exact account IDs you want to roll back.
--   2. Run inside sub2api-postgres:
--        psql -U "$POSTGRES_USER" -d "$POSTGRES_DB" -v ON_ERROR_STOP=1 -f rollback_accounts.sql

WITH changed AS (
    UPDATE accounts AS a
    SET extra = COALESCE(a.extra, '{}'::jsonb)
            - 'openai_simulate_cache_creation'
            - 'openai_simulate_cache_creation_keep_input',
        updated_at = now()
    WHERE a.id IN (1001, 1002)
      AND a.platform = 'openai'
      AND a.deleted_at IS NULL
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
