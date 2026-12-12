#!/bin/bash
# usage: run.sh <name> <cold|warm> <market> <cutoffSig>  — one fresh-process startup backfill (emptied tables).
# Needs: pg.sh start + apply.sh + node mkjwt.mjs $D + prest.sh (background) + out/live.json.
H=$(cd "$(dirname "$0")" && pwd); . "$H/env.sh"
NAME=$1; MODE=$2; MK=$3; CUT=$4; OUT=$H/../out/runs/$NAME; rm -rf "$OUT"; mkdir -p "$OUT" "$D/home"
P() { "$PG/psql" -h "$D" -p "$PGPORT_S" -U postgres -d "$DB" -X -q -v ON_ERROR_STOP=1 "$@"; }
P -c "TRUNCATE trades, v22_events, skipped_signatures, trade_indexer_cursor, market_stats, lp_vault_events, lp_vault_positions, lp_vault_sync_cursor, markets CASCADE" || exit 1
Z=11111111111111111111111111111111
P -c "INSERT INTO markets(slab_address, mint_address, deployer, network) VALUES ('$MK','$Z','$Z','devnet')" || exit 1
JWT=$(cat "$D/service.jwt")
cd "$WT" && env -i PATH=/opt/homebrew/bin:/usr/bin:/bin HOME="$D/home" NODE_ENV=development NETWORK=devnet PROGRAM_ID=$WRAPPER \
  RPC_URL=http://127.0.0.1:$RPC_PORT/primary FALLBACK_RPC_URL=http://127.0.0.1:$RPC_PORT/fallback \
  SUPABASE_URL=http://127.0.0.1:$PROXY_PORT SUPABASE_KEY="$JWT" SUPABASE_SERVICE_ROLE_KEY="$JWT" \
  WHA_RPC_PORT=$RPC_PORT CLB_PROXY_PORT=$PROXY_PORT CLB_PREST_PORT=$PREST_PORT CLB_TXDIR=$TXDIR CLB_CHAIN=$CHAIN CLB_LIVE=$LIVE CLB_WT=$WT \
  CLB_MODE=$MODE CLB_MARKET=$MK CLB_CUTOFF=$CUT CLB_BASE=$(git -C "$WT" rev-parse --short HEAD) \
  CLB_OUT=$OUT/result.json node --import tsx "$H/driver.mts" > "$OUT/driver.log" 2>&1
echo "driver exit $?" >> "$OUT/driver.log"
P -At -c "select row_to_json(x)::text from public.skipped_signatures x" > "$OUT/skipped.jsonl"
P -At -c "select row_to_json(x)::text from public.trade_indexer_cursor x" > "$OUT/cursors.jsonl"
echo "$NAME: $(tail -1 "$OUT/driver.log") trades=$(P -At -c 'select count(*) from trades') skipped=$(wc -l < "$OUT/skipped.jsonl")"
