-- plain single-table view: owner rights bypass RLS, Supabase default ACL gives anon ALL, view is auto-updatable
CREATE VIEW public.m5_lp_positions AS SELECT * FROM lp_vault_positions;
