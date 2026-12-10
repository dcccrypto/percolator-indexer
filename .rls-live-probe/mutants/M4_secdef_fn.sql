-- SECURITY DEFINER function reachable by anon (default ACL grants EXECUTE)
CREATE FUNCTION public.m4_reset_cursor(p text) RETURNS void LANGUAGE sql SECURITY DEFINER AS
  $$ DELETE FROM trade_indexer_cursor WHERE network = coalesce(p, network) $$;
