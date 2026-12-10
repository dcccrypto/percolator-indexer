-- authenticated may flip one markets column (column grant + UPDATE policy)
GRANT UPDATE (keeper_status) ON markets TO authenticated;
CREATE POLICY m2 ON markets FOR UPDATE TO authenticated USING (true) WITH CHECK (true);
