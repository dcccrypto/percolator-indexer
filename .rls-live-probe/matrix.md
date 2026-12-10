## Role x object x verb matrix ([supa] applied 26 migration files (25 supabase/migrations + 1 migrations/) at a3218d1948795247e044d0915e2b0999fe05374c, 0 failure(s); [plain] applied 26 migration files (25 supabase/migrations + 1 migrations/) at a3218d1948795247e044d0915e2b0999fe05374c, 0 failure(s))

### Raw SQL (SET ROLE), DB rls_supa

| object | kind | anon SELECT | anon INSERT | anon UPDATE | anon DELETE | anon TRUNCATE | authenticated SELECT | authenticated INSERT | authenticated UPDATE | authenticated DELETE | authenticated TRUNCATE | anon cols readable | any col write (anon/auth) |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| auto_fund_log | r | no | no | no | no | no | no | no | no | no | no | none | none |
| devnet_airdrop_claims | r | no | no | no | no | no | no | no | no | no | no | none | none |
| devnet_mints | r | no | no | no | no | no | no | no | no | no | no | none | none |
| faucet_claims | r | no | no | no | no | no | no | no | no | no | no | none | none |
| lp_vault_events | r | no | no | no | no | no | no | no | no | no | no | none | none |
| lp_vault_positions | r | no | no | no | no | no | no | no | no | no | no | none | none |
| lp_vault_sync_cursor | r | no | no | no | no | no | no | no | no | no | no | none | none |
| market_challenges | r | no | no | no | no | no | no | no | no | no | no | none | none |
| market_stats | r | **ALLOW** 1 | no | no | no | no | **ALLOW** 1 | no | no | no | no | all 8 | none |
| markets | r | **ALLOW** 1 | no | no | no | no | **ALLOW** 1 | no | no | no | no | all 24 | none |
| oracle_markets | r | **ALLOW** 1 | no | no | no | no | **ALLOW** 1 | no | no | no | no | all 8 | none |
| skipped_signatures | r | no | no | no | no | no | no | no | no | no | no | none | none |
| trade_indexer_cursor | r | no | no | no | no | no | no | no | no | no | no | none | none |
| trades | r | no | no | no | no | no | no | no | no | no | no | 4/15: created_at, size, size_provenance, trader | none |
| v22_events | r | no | no | no | no | no | no | no | no | no | no | none | none |
| markets_with_stats | v | **ALLOW** 1 | no (55000 view not updatable) | no (55000 view not updatable) | no (55000 view not updatable) | no (42809 not a table) | **ALLOW** 1 | no (55000 view not updatable) | no (55000 view not updatable) | no (55000 view not updatable) | no (42809 not a table) | all 29 | none |

| function | anon EXECUTE | authenticated EXECUTE |
|---|---|---|
| cleanup_old_trades(integer) | no | no |
| set_updated_at() | no (0A000 trigger fn) | no (0A000 trigger fn) |
| volume_24h_by_slab(text) | no | no |

### Raw SQL (SET ROLE), DB rls_plain

| object | kind | anon SELECT | anon INSERT | anon UPDATE | anon DELETE | anon TRUNCATE | authenticated SELECT | authenticated INSERT | authenticated UPDATE | authenticated DELETE | authenticated TRUNCATE | anon cols readable | any col write (anon/auth) |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| auto_fund_log | r | no | no | no | no | no | no | no | no | no | no | none | none |
| devnet_airdrop_claims | r | no | no | no | no | no | no | no | no | no | no | none | none |
| devnet_mints | r | no | no | no | no | no | no | no | no | no | no | none | none |
| faucet_claims | r | no | no | no | no | no | no | no | no | no | no | none | none |
| lp_vault_events | r | no | no | no | no | no | no | no | no | no | no | none | none |
| lp_vault_positions | r | no | no | no | no | no | no | no | no | no | no | none | none |
| lp_vault_sync_cursor | r | no | no | no | no | no | no | no | no | no | no | none | none |
| market_challenges | r | no | no | no | no | no | no | no | no | no | no | none | none |
| market_stats | r | **ALLOW** 1 | no | no | no | no | **ALLOW** 1 | no | no | no | no | all 8 | none |
| markets | r | **ALLOW** 1 | no | no | no | no | **ALLOW** 1 | no | no | no | no | all 24 | none |
| oracle_markets | r | **ALLOW** 1 | no | no | no | no | **ALLOW** 1 | no | no | no | no | all 8 | none |
| skipped_signatures | r | no | no | no | no | no | no | no | no | no | no | none | none |
| trade_indexer_cursor | r | no | no | no | no | no | no | no | no | no | no | none | none |
| trades | r | no | no | no | no | no | no | no | no | no | no | 4/15: created_at, size, size_provenance, trader | none |
| v22_events | r | no | no | no | no | no | no | no | no | no | no | none | none |
| markets_with_stats | v | **ALLOW** 1 | no (55000 view not updatable) | no (55000 view not updatable) | no (55000 view not updatable) | no (42809 not a table) | **ALLOW** 1 | no (55000 view not updatable) | no (55000 view not updatable) | no (55000 view not updatable) | no (42809 not a table) | all 29 | none |

| function | anon EXECUTE | authenticated EXECUTE |
|---|---|---|
| cleanup_old_trades(integer) | no | no |
| set_updated_at() | no (0A000 trigger fn) | no (0A000 trigger fn) |
| volume_24h_by_slab(text) | no | no |

### Real PostgREST 16.6 over rls_supa (none = no Authorization header; service_role = control; every request rolled back)

| object | none SELECT | none INSERT | none UPDATE | none DELETE | anon SELECT | anon INSERT | anon UPDATE | anon DELETE | authenticated SELECT | authenticated INSERT | authenticated UPDATE | authenticated DELETE | service_role SELECT | service_role INSERT | service_role UPDATE | service_role DELETE |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| market_challenges | 401 no | 401 no | no | 401 no | 401 no | 401 no | no | 401 no | 403 no | 403 no | no | 403 no | 200 **ALLOW** 1 | 400 grant ok (23502) | **ALLOW** 2/7 cols | 204 **ALLOW** 1 |
| lp_vault_sync_cursor | 401 no | 401 no | no | 401 no | 401 no | 401 no | no | 401 no | 403 no | 403 no | no | 403 no | 200 **ALLOW** 1 | 400 grant ok (23502) | grant ok (23502) (mixed) | 204 **ALLOW** 1 |
| market_stats | 200 **ALLOW** 1 | 401 no | no | 401 no | 200 **ALLOW** 1 | 401 no | no | 401 no | 200 **ALLOW** 1 | 403 no | no | 403 no | 200 **ALLOW** 1 | 400 grant ok (23502) | **ALLOW** 5/8 cols | 204 **ALLOW** 1 |
| v22_events | 401 no | 401 no | no | 401 no | 401 no | 401 no | no | 401 no | 403 no | 403 no | no | 403 no | 200 **ALLOW** 1 | 400 grant ok (23502) | **ALLOW** 7/15 cols | 204 **ALLOW** 1 |
| markets | 200 **ALLOW** 1 | 401 no | no | 401 no | 200 **ALLOW** 1 | 401 no | no | 401 no | 200 **ALLOW** 1 | 403 no | no | 403 no | 200 **ALLOW** 1 | 400 grant ok (23502) | **ALLOW** 11/24 cols | 204 **ALLOW** 1 |
| lp_vault_positions | 401 no | 401 no | no | 401 no | 401 no | 401 no | no | 401 no | 403 no | 403 no | no | 403 no | 200 **ALLOW** 1 | 400 grant ok (23502) | **ALLOW** 6/19 cols | 204 **ALLOW** 1 |
| devnet_mints | 401 no | 401 no | no | 401 no | 401 no | 401 no | no | 401 no | 403 no | 403 no | no | 403 no | 200 **ALLOW** 1 | 400 grant ok (23502) | **ALLOW** 5/10 cols | 204 **ALLOW** 1 |
| lp_vault_events | 401 no | 401 no | no | 401 no | 401 no | 401 no | no | 401 no | 403 no | 403 no | no | 403 no | 200 **ALLOW** 1 | 400 grant ok (23502) | **ALLOW** 5/15 cols | 204 **ALLOW** 1 |
| trades | 401 no (cols 4/15: trader, size, created_at, size_provenance) | 401 no | no | 401 no | 401 no (cols 4/15: trader, size, created_at, size_provenance) | 401 no | no | 401 no | 403 no (cols 4/15: trader, size, created_at, size_provenance) | 403 no | no | 403 no | 200 **ALLOW** 1 | 400 grant ok (23502) | **ALLOW** 8/15 cols | 204 **ALLOW** 1 |
| trade_indexer_cursor | 401 no | 401 no | no | 401 no | 401 no | 401 no | no | 401 no | 403 no | 403 no | no | 403 no | 200 **ALLOW** 1 | 400 grant ok (23502) | grant ok (23502) (mixed) | 204 **ALLOW** 1 |
| oracle_markets | 200 **ALLOW** 1 | 401 no | no | 401 no | 200 **ALLOW** 1 | 401 no | no | 401 no | 200 **ALLOW** 1 | 403 no | no | 403 no | 200 **ALLOW** 1 | 400 grant ok (23502) | **ALLOW** 5/8 cols | 204 **ALLOW** 1 |
| skipped_signatures | 401 no | 401 no | no | 401 no | 401 no | 401 no | no | 401 no | 403 no | 403 no | no | 403 no | 200 **ALLOW** 1 | 400 grant ok (23502) | **ALLOW** 4/8 cols | 204 **ALLOW** 1 |
| markets_with_stats | 200 **ALLOW** 1 | 500 no (55000 view not updatable) | no (55000 view not updatable) | 500 no (55000 view not updatable) | 200 **ALLOW** 1 | 500 no (55000 view not updatable) | no (55000 view not updatable) | 500 no (55000 view not updatable) | 200 **ALLOW** 1 | 500 no (55000 view not updatable) | no (55000 view not updatable) | 500 no (55000 view not updatable) | 200 **ALLOW** 1 | 500 no (55000 view not updatable) | no (55000 view not updatable) | 500 no (55000 view not updatable) |
| faucet_claims | 401 no | 401 no | no | 401 no | 401 no | 401 no | no | 401 no | 403 no | 403 no | no | 403 no | 200 **ALLOW** 1 | 400 grant ok (23502) | grant ok (23502) (mixed) | 204 **ALLOW** 1 |
| devnet_airdrop_claims | 401 no | 401 no | no | 401 no | 401 no | 401 no | no | 401 no | 403 no | 403 no | no | 403 no | 200 **ALLOW** 1 | 400 grant ok (23502) | grant ok (23502) (mixed) | 204 **ALLOW** 1 |
| auto_fund_log | 401 no | 401 no | no | 401 no | 401 no | 401 no | no | 401 no | 403 no | 403 no | no | 403 no | 200 **ALLOW** 1 | 400 grant ok (23502) | grant ok (23502) (mixed) | 204 **ALLOW** 1 |

| rpc | args | none POST | none GET | anon POST | anon GET | authenticated POST | authenticated GET | service_role POST | service_role GET |
|---|---|---|---|---|---|---|---|---|---|
| cleanup_old_trades | days_to_keep | 401 no | 401 no | 401 no | 401 no | 403 no | 403 no | 204 **ALLOW** 1 | 405 n/a (25006 GET=read-only tx) |
| volume_24h_by_slab | p_network | 401 no | 404 n/a (PGRST202 args required) | 401 no | 404 n/a (PGRST202 args required) | 403 no | 404 n/a (PGRST202 args required) | 200 **ALLOW** 0 | 404 n/a (PGRST202 args required) |

- openapi-anon (none): /market_stats,/markets,/markets_with_stats,/oracle_markets,/trades
- openapi-service (service_role): auto_fund_log,devnet_airdrop_claims,devnet_mints,faucet_claims,lp_vault_events,lp_vault_positions,lp_vault_sync_cursor,market_challenges,market_stats,markets,markets_with_stats,oracle_markets,rpc/cleanup_old_trades,rpc/volume_24h_by_slab,skipped_signatures,trade_indexer_cursor,trades,v22_events

### Automatic flags
- anon/authenticated/no-header WRITE that passed the privilege check (ran, or failed only on data): 0
- anon/authenticated/no-header function call that passed the privilege check: 0
- client reads of rows outside the intended public set: 0
- SECURITY DEFINER functions outside pg_catalog/information_schema: 0
- views: 1, without security_invoker: 0
