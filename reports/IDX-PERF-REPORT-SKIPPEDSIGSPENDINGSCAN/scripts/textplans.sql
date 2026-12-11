-- textplans.sql: one EXPLAIN (ANALYZE, BUFFERS) text plan per captured statement on the currently loaded data.
-- Same prepared statements as bench.mjs (SQL text verbatim from out/captured-sql.txt). Writes are rolled back.
SET ROLE service_role;
PREPARE r1(bigint, bigint) AS WITH pgrst_source AS ( SELECT "public"."skipped_signatures".* FROM "public"."skipped_signatures" WHERE  "public"."skipped_signatures"."reindexed_at" IS NULL  ORDER BY "public"."skipped_signatures"."skipped_at" ASC  LIMIT $1 OFFSET $2 )  SELECT null::bigint AS total_result_set, pg_catalog.count(_postgrest_t) AS page_total, coalesce(json_agg(_postgrest_t), '[]') AS body, nullif(current_setting('response.headers', true), '') AS response_headers, nullif(current_setting('response.status', true), '') AS response_status, '' AS response_inserted FROM ( SELECT * FROM pgrst_source ) _postgrest_t;
PREPARE r2 AS WITH pgrst_source AS ( SELECT "public"."skipped_signatures".* FROM "public"."skipped_signatures" WHERE  "public"."skipped_signatures"."reindexed_at" IS NULL    )  SELECT pg_catalog.count(_postgrest_t) AS total_result_set, pg_catalog.count(_postgrest_t) AS page_total, ''::text AS body, nullif(current_setting('response.headers', true), '') AS response_headers, nullif(current_setting('response.status', true), '') AS response_status, '' AS response_inserted FROM ( SELECT * FROM pgrst_source ) _postgrest_t;
PREPARE r2b AS WITH pgrst_source AS ( SELECT "public"."skipped_signatures"."skipped_at" FROM "public"."skipped_signatures" WHERE  "public"."skipped_signatures"."reindexed_at" IS NULL    )  SELECT pg_catalog.count(_postgrest_t) AS total_result_set, pg_catalog.count(_postgrest_t) AS page_total, ''::text AS body, nullif(current_setting('response.headers', true), '') AS response_headers, nullif(current_setting('response.status', true), '') AS response_status, '' AS response_inserted FROM ( SELECT * FROM pgrst_source ) _postgrest_t;
PREPARE r3(text, text, bigint, bigint) AS WITH pgrst_source AS ( SELECT "public"."skipped_signatures".* FROM "public"."skipped_signatures" WHERE  "public"."skipped_signatures"."reindexed_at" IS NULL AND  "public"."skipped_signatures"."source" = $1 AND  "public"."skipped_signatures"."network" = $2  ORDER BY "public"."skipped_signatures"."skipped_at" ASC  LIMIT $3 OFFSET $4 )  SELECT null::bigint AS total_result_set, pg_catalog.count(_postgrest_t) AS page_total, coalesce(json_agg(_postgrest_t), '[]') AS body, nullif(current_setting('response.headers', true), '') AS response_headers, nullif(current_setting('response.status', true), '') AS response_status, '' AS response_inserted FROM ( SELECT * FROM pgrst_source ) _postgrest_t;
PREPARE r4(json, text, text) AS WITH pgrst_source AS (UPDATE "public"."skipped_signatures" SET "reindexed_at" = "pgrst_body"."reindexed_at" FROM (SELECT $1 AS json_data) pgrst_payload, LATERAL (SELECT "reindexed_at" FROM json_to_record(pgrst_payload.json_data) AS _("reindexed_at" timestamp with time zone) ) pgrst_body  WHERE  "public"."skipped_signatures"."signature" = $2 AND  "public"."skipped_signatures"."source" = $3 RETURNING 1) SELECT '' AS total_result_set, pg_catalog.count(_postgrest_t) AS page_total, array[]::text[] AS header, ''::text AS body, nullif(current_setting('response.headers', true), '') AS response_headers, nullif(current_setting('response.status', true), '') AS response_status, '' AS response_inserted FROM (SELECT * FROM pgrst_source) _postgrest_t;
PREPARE w(json) AS WITH pgrst_source AS (INSERT INTO "public"."skipped_signatures"("error", "network", "signature", "slab", "source") SELECT "pgrst_body"."error", "pgrst_body"."network", "pgrst_body"."signature", "pgrst_body"."slab", "pgrst_body"."source" FROM (SELECT $1 AS json_data) pgrst_payload, LATERAL (SELECT "error", "network", "signature", "slab", "source" FROM json_to_recordset(pgrst_payload.json_data) AS _("error" text, "network" text, "signature" text, "slab" text, "source" text) ) pgrst_body  ON CONFLICT("signature", "source") DO NOTHING RETURNING 1) SELECT '' AS total_result_set, pg_catalog.count(_postgrest_t) AS page_total, array[]::text[] AS header, ''::text AS body, nullif(current_setting('response.headers', true), '') AS response_headers, nullif(current_setting('response.status', true), '') AS response_status, '' AS response_inserted FROM (SELECT * FROM pgrst_source) _postgrest_t;
\echo '=== R1 oldest 100 pending'
EXPLAIN (ANALYZE, BUFFERS) EXECUTE r1(100, 0);
\echo '=== R2 count=exact head, select=* (as a pending-count alert would issue it)'
EXPLAIN (ANALYZE, BUFFERS) EXECUTE r2;
\echo '=== R2b count=exact head, select=skipped_at (proposed query change)'
EXPLAIN (ANALYZE, BUFFERS) EXECUTE r2b;
\echo '=== R3 oldest 100 pending, source=trade-indexer network=devnet'
EXPLAIN (ANALYZE, BUFFERS) EXECUTE r3('trade-indexer', 'devnet', 100, 0);
\echo '=== R3b oldest 100 pending, source=creator-lookup (5%) network=devnet'
EXPLAIN (ANALYZE, BUFFERS) EXECUTE r3('creator-lookup', 'devnet', 100, 0);
\echo '=== R4 mark one reindexed (rolled back)'
BEGIN;
SELECT signature AS s4, source AS src4 FROM skipped_signatures WHERE reindexed_at IS NULL ORDER BY id DESC LIMIT 1 \gset
EXPLAIN (ANALYZE, BUFFERS) EXECUTE r4('{"reindexed_at":"2026-12-11T21:00:00Z"}', :'s4', :'src4');
ROLLBACK;
\echo '=== W writer upsert, 10 new rows (rolled back)'
BEGIN;
SELECT json_agg(json_build_object('signature', 'TxtPlanNew' || g || repeat('z', 70), 'source', 'trade-indexer', 'slab', 'SlabTxt', 'network', 'devnet', 'error', 'getParsedTransactions returned null 3+ polls')) AS wj FROM generate_series(1, 10) g \gset
EXPLAIN (ANALYZE, BUFFERS) EXECUTE w(:'wj');
ROLLBACK;
\echo '=== W writer upsert, 10 duplicate rows (rolled back)'
BEGIN;
SELECT json_agg(json_build_object('signature', signature, 'source', source, 'slab', slab, 'network', network, 'error', 're-skip')) AS dj FROM (SELECT * FROM skipped_signatures ORDER BY id LIMIT 10 OFFSET 5000) d \gset
EXPLAIN (ANALYZE, BUFFERS) EXECUTE w(:'dj');
ROLLBACK;
