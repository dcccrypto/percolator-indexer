-- upsertEvents shape (src/lpVault/store.ts:304-306): one statement per transaction, 3 new rows,
-- registry Zipf-skewed like the seed, wallet from the same 80k pool, slot at the head.
\set r random_zipfian(1, 60, 1.3)
\set u random_zipfian(1, 80000, 1.01)
\set s random(530000000, 531000000)
INSERT INTO lp_vault_events (signature, ix_index, network, kind, program_id, market_slab, registry, user_wallet, lp_mint, collateral_atoms, lp_amount, domain, slot, block_time)
SELECT md5(random()::text)||md5(random()::text)||substr(md5(random()::text),1,24), g, 'devnet', 'deposit', 'P',
       substr(md5('mkt'||:r)||md5('m2'||:r),1,44), substr(md5('reg'||:r)||md5('r2'||:r),1,44),
       substr(md5('w'||:u)||md5('w2'||:u),1,44), 'l', 1000, 5, NULL, :s, now()
FROM generate_series(0, 2) g
ON CONFLICT (signature, ix_index) DO NOTHING;
