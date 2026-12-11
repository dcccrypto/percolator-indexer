-- load.sql -v n=<rows>: reset skipped_signatures (scratch DB sps only) and load :n rows.
-- Mix (deterministic, hashtext-seeded per row):
--   signature: 88-char base58-alphabet string (sha512 -> base64, non-base58 chars mapped), unique
--   source: 60% trade-indexer, 20% v22-events, 15% lp-vault, 5% creator-lookup (the 4 values the writers send)
--   slab: one of 71 slab-like 44-char keys (71 = v2.2 devnet market count); network: devnet
--   error: one of 6 real-shaped messages (40..300 chars); skipped_at: spread evenly over the last 90 days, id order = time order
--   pending: 10% reindexed_at NULL (uniform over time); 90% reindexed_at = skipped_at + 0..3599 s
\set ON_ERROR_STOP 1
TRUNCATE skipped_signatures RESTART IDENTITY;
INSERT INTO skipped_signatures (signature, source, slab, network, error, skipped_at, reindexed_at)
SELECT
  translate(encode(sha512(convert_to(g::text || ':sig', 'UTF8')), 'base64'), '+/=0OIl', 'pqrstuv'),
  CASE WHEN hs < 60 THEN 'trade-indexer' WHEN hs < 80 THEN 'v22-events' WHEN hs < 95 THEN 'lp-vault' ELSE 'creator-lookup' END,
  translate(substr(encode(sha512(convert_to((abs(hashtext(g::text || ':k')) % 71)::text || ':slab', 'UTF8')), 'base64'), 1, 44), '+/=0OIl', 'pqrstuv'),
  'devnet',
  (ARRAY[
    'getParsedTransactions returned null 3+ polls',
    'tx unreadable: Transaction version (1) is not supported by the requesting client',
    'v22_events insert failed: duplicate key value violates unique constraint',
    'RPC 429 Too Many Requests after 5 retries (rate limited); skipping signature window tail and recording for re-index once the limiter drains',
    'Error: failed to get transaction: Error: 503 Service Unavailable: {"jsonrpc":"2.0","error":{"code":-32005,"message":"Node is behind by 152 slots"},"id":"d7c3"} while reading signature page for slab; transaction skipped and recorded for re-index (X-1)',
    'decode error: unexpected account data length 1288'
  ])[1 + abs(hashtext(g::text || ':e')) % 6],
  ts,
  CASE WHEN abs(hashtext(g::text || ':p')) % 10 = 0 THEN NULL ELSE ts + make_interval(secs => abs(hashtext(g::text || ':r')) % 3600) END
FROM (
  SELECT g, abs(hashtext(g::text || ':s')) % 100 AS hs,
         timestamptz '2026-12-11 00:00:00+00' - interval '90 days' + (g::float8 / :n) * interval '90 days' AS ts
  FROM generate_series(1, :n) g
) s;
VACUUM (ANALYZE) skipped_signatures;
