-- report.sql — run after the verbatim 20260903120000 migration. Reads w, truth, pre_ids.
\pset footer off
\echo '== A. NULL-sig same-key pairs (500 per class): who survives step 1'
WITH pair AS (
  SELECT w.cls, t.asset_index,
         min(w.seq) FILTER (WHERE w.outcome = 'stored')                     AS first_seq,
         max(w.seq) FILTER (WHERE w.outcome = 'stored')                     AS second_seq
  FROM w JOIN pre_ids p ON p.id = w.id JOIN pre_rows t ON t.id = w.id
  WHERE w.cls LIKE 'A_\_%' AND w.cls <> 'A5_distinct_nullsig'
  GROUP BY w.cls, t.asset_index
), surv AS (
  SELECT pair.cls, w.seq, w.writer, tr.side, tr.size, tr.price,
         (w.seq = pair.first_seq) AS is_first
  FROM pair JOIN w ON w.seq IN (pair.first_seq, pair.second_seq)
  JOIN trades tr ON tr.id = w.id
)
SELECT cls,
       count(*)                                         AS pairs,
       count(*) FILTER (WHERE is_first)                 AS survivor_first_written,
       count(*) FILTER (WHERE NOT is_first)             AS survivor_second_written,
       count(*) FILTER (WHERE writer = 'hyp_good')      AS survivor_correct,
       count(*) FILTER (WHERE writer = 'hyp_bad')       AS survivor_worse
FROM surv GROUP BY cls ORDER BY cls;

\echo '== A0. Is "lowest id" the first-written row? (all A pairs, id is UUID gen_random_uuid())'
WITH pair AS (
  SELECT w.cls, t.asset_index, array_agg(w.id ORDER BY w.seq) AS ids
  FROM w JOIN pre_rows t ON t.id = w.id
  WHERE w.cls LIKE 'A_\_%' AND w.cls <> 'A5_distinct_nullsig'
  GROUP BY w.cls, t.asset_index
)
SELECT count(*) AS pairs,
       count(*) FILTER (WHERE ids[1] < ids[2]) AS lowest_id_is_first_written,
       round(100.0 * count(*) FILTER (WHERE ids[1] < ids[2]) / count(*), 1) AS pct
FROM pair;

\echo '== Per-class (A5, B, C, D): writes, rows before/after step 1, survivors vs truth'
WITH cls AS (SELECT DISTINCT cls FROM truth),
writes AS (
  SELECT cls, string_agg(writer || ':' || outcome, ' > ' ORDER BY seq) AS write_seq FROM w GROUP BY cls
),
before AS (
  SELECT w.cls, count(*) FILTER (WHERE NOT r.is_liquidation) AS fills_before,
         count(*) FILTER (WHERE r.is_liquidation) AS markers_before
  FROM w JOIN pre_rows r ON r.id = w.id GROUP BY w.cls
),
after AS (
  SELECT w.cls,
         count(*) FILTER (WHERE NOT r.is_liquidation) AS fills_after,
         count(*) FILTER (WHERE r.is_liquidation)     AS markers_after,
         string_agg(CASE WHEN NOT r.is_liquidation THEN
                      w.writer || '[' || r.slab_address || ' leg' || r.leg_index || ' ' || r.side || ' ' ||
                      coalesce(r.size::text,'NULL') || ' @' || coalesce(r.price::text,'NULL') || ' ' ||
                      CASE WHEN EXISTS (SELECT 1 FROM truth t WHERE t.cls = w.cls AND t.slab = r.slab_address
                                          AND t.asset = r.asset_index AND t.side IS NOT DISTINCT FROM r.side
                                          AND t.size IS NOT DISTINCT FROM r.size AND t.price = r.price)
                           THEN 'OK' ELSE 'WRONG' END || ']' END, ' ' ORDER BY w.seq) AS surviving_fills
  FROM w JOIN trades r ON r.id = w.id GROUP BY w.cls
),
want AS (SELECT cls, count(*) AS true_fills FROM truth GROUP BY cls)
SELECT c.cls, want.true_fills, b.fills_before, b.markers_before,
       coalesce(a.fills_after,0) AS fills_after, coalesce(a.markers_after,0) AS markers_after,
       a.surviving_fills, wr.write_seq
FROM cls c JOIN want USING (cls) JOIN writes wr USING (cls)
LEFT JOIN before b USING (cls) LEFT JOIN after a USING (cls)
ORDER BY c.cls;

\echo '== Step 1 deletions by class'
SELECT w.cls, count(*) AS deleted_by_step1
FROM w JOIN pre_ids p ON p.id = w.id
WHERE NOT EXISTS (SELECT 1 FROM trades t WHERE t.id = w.id)
GROUP BY w.cls ORDER BY w.cls;
