#!/bin/bash
# usage: run.sh <name> [minutes]   — one live ingest-lag run of the REAL indexer (src/index.ts via tsx) against public
# devnet (read-only forwarder) and the scratch PG16 + PostgREST. Needs: pg.sh start, apply.sh, node mkjwt.mjs $D.
# Launch at default priority (agent processes run at Background PRI 4):
#   launchctl submit -l ilag.run -- /bin/bash <this dir>/run.sh <name> 60 ; wait for out/<name>/done ; launchctl remove ilag.run
# Output: out/<name>/{rpc.jsonl,sigtimes.jsonl,idx.log,lag.jsonl,trades.csv,v22_events.csv,done}
export PATH=/opt/homebrew/bin:/usr/bin:/bin:/usr/sbin:/sbin
H=$(cd "$(dirname "$0")" && pwd); . "$H/env.sh"
NAME=$1; MIN=${2:-60}; O=$H/out/$NAME; mkdir -p "$O" "$D/home"
# launchctl submit restarts the job when it exits: never run twice into the same out dir (a rerun truncates the DB).
[ -e "$O/start" ] && { sleep 3600; exit 0; }
P() { "$PG/psql" -h "$D" -p "$PGPORT_S" -U postgres -d "$DB" -X -q -v ON_ERROR_STOP=1 "$@"; }
P -c "TRUNCATE trades, v22_events, skipped_signatures, trade_indexer_cursor, market_stats, lp_vault_events, lp_vault_positions, lp_vault_sync_cursor, markets CASCADE" > "$O/truncate.log" 2>&1
PREST_PORT=$PREST_PORT D=$D DB=$DB PGPORT_S=$PGPORT_S bash "$H/prest.sh" > "$O/prest.log" 2>&1 & PREST_PID=$!
UPSTREAM=$UPSTREAM PREST_PORT=$PREST_PORT PROXY_PORT=$PROXY_PORT RPC_PORT=$RPC_PORT node "$H/fwd.mjs" "$O" > "$O/fwd.log" 2>&1 & FWD_PID=$!
sleep 2
JWT=$(cat "$D/service.jwt")
date +%s > "$O/start"
cd "$WT" && env -i PATH=/opt/homebrew/bin:/usr/bin:/bin HOME="$D/home" NODE_ENV=development NETWORK=devnet \
  PROGRAM_ID=$WRAPPER ALL_PROGRAM_IDS=$WRAPPER INDEXER_PORT=$IDX_PORT \
  RPC_URL=http://127.0.0.1:$RPC_PORT/ FALLBACK_RPC_URL=http://127.0.0.1:$RPC_PORT/ \
  SUPABASE_URL=http://127.0.0.1:$PROXY_PORT SUPABASE_KEY="$JWT" SUPABASE_SERVICE_ROLE_KEY="$JWT" \
  "$WT/node_modules/.bin/tsx" src/index.ts > "$O/idx.log" 2>&1 & IDX_PID=$!
echo "prest $PREST_PID fwd $FWD_PID idx $IDX_PID" > "$O/pids"
END=$(( $(date +%s) + MIN*60 ))
while [ "$(date +%s)" -lt "$END" ]; do
  sleep 30
  { printf '{"t":%s,"lag":' "$(date +%s)"; curl -s -m 10 "http://127.0.0.1:$IDX_PORT/health/lag" || printf 'null'; printf '}\n'; } >> "$O/lag.jsonl"
done
kill $IDX_PID; sleep 3; kill -9 $IDX_PID 2>/dev/null
P -c "\copy (select tx_signature, slab_address, asset_index, leg_index, side, size, price, is_liquidation, extract(epoch from created_at) as created from trades order by created_at) to '$O/trades.csv' csv header"
P -c "\copy (select * from v22_events) to '$O/v22_events.csv' csv header" 2>/dev/null
P -At -c "select 'markets', count(*) from markets union all select 'trades', count(*) from trades union all select 'v22_events', count(*) from v22_events union all select 'cursors', count(*) from trade_indexer_cursor" > "$O/counts.txt"
kill $FWD_PID $PREST_PID
date +%s > "$O/done"
