-- anon may insert fake trades (grant + permissive INSERT policy)
GRANT INSERT ON trades TO anon;
CREATE POLICY m1 ON trades FOR INSERT TO anon WITH CHECK (true);
