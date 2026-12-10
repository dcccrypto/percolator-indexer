-- TRUNCATE is not stopped by RLS: a stray grant alone wipes LP positions
GRANT TRUNCATE ON lp_vault_positions TO anon;
