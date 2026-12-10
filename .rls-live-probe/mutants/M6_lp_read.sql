-- money table made readable to the browser
GRANT SELECT ON lp_vault_positions TO anon;
CREATE POLICY m6 ON lp_vault_positions FOR SELECT TO anon USING (true);
