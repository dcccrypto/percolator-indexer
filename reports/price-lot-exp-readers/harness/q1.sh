#!/bin/bash
# q1.sh : what each price_lot_exp state looks like on the write and read side of real PostgREST 16.6.
# Writes 5 rows as service_role with the exact body shape src/db/insertTradeRow.ts toDbRow() sends
# (ple 0 priced / ple NULL marker / ple key omitted = the PGRST204 fallback / ple 6 / ple 16 out of range),
# reads them back as service_role, authenticated and anon, calls volume_24h_by_slab over /rpc and reads
# markets_with_stats. Then seeds seed3.sql and runs the launch readers (run.mjs) on it.
set -u
H=$(cd "$(dirname "$0")" && pwd)
D=${PLE_D:-/tmp/idx-ple-20261210}; PORT=${PLE_PGPORT:-55652}; PR=http://127.0.0.1:${PLE_PRPORT:-54652}
PSQL=(/opt/homebrew/opt/postgresql@16/bin/psql -h "$D" -p "$PORT" -U postgres -X -d plx)
SVC="Authorization: Bearer $(cat "$D/service_role.jwt")"; AUTH="Authorization: Bearer $(cat "$D/authenticated.jwt")"
SLAB=PLXq1Market11111111111111111111111111111111
"${PSQL[@]}" -qc "TRUNCATE trades, market_stats CASCADE" -c "DELETE FROM markets WHERE slab_address='$SLAB'" \
  -c "INSERT INTO markets (slab_address, mint_address, deployer, symbol, name, network) VALUES ('$SLAB','PLXMint11111111111111111111111111111111111','PLXDeployer111111111111111111111111111111111','Q1','q1','devnet')"
row() { # sig price ple-json-or-OMIT
  local ple=""; [ "$3" != OMIT ] && ple=", \"price_lot_exp\": $3"
  printf '{"slab_address":"%s","trader":"PLXq1Trader","side":"long","size":1000000,"price":%s,"fee":0,"tx_signature":"%s","asset_index":0,"leg_index":0,"is_liquidation":false,"size_provenance":"matcher_exact"%s,"network":"devnet"}' "$SLAB" "$2" "$1" "$ple"
}
echo "== writes (POST /trades as service_role, toDbRow body shape; lot_exp 6 market, true per-token price 0.000002)"
for spec in "q1_ple0 0.000002 0" "q1_marker null null" "q1_omit 0.000002 OMIT" "q1_ple6 2 6" "q1_ple16 2 16" "q1_pleneg 2 -1"; do
  set -- $spec
  code=$(curl -s -o /tmp/q1.body -w '%{http_code}' -X POST "$PR/trades" -H "$SVC" -H 'Content-Type: application/json' -H 'Prefer: return=minimal' -d "$(row $1 $2 $3)")
  echo "$1 price=$2 ple=$3 -> HTTP $code $(head -c 160 /tmp/q1.body)"
done
echo "== read back as service_role"
curl -s "$PR/trades?select=tx_signature,price,price_lot_exp&slab_address=eq.$SLAB&order=tx_signature" -H "$SVC"; echo
echo "== read as authenticated / anon (expect denied: no client SELECT on trades since 20261119)"
curl -s -w ' HTTP %{http_code}' "$PR/trades?select=price,price_lot_exp&limit=1" -H "$AUTH"; echo
curl -s -w ' HTTP %{http_code}' "$PR/trades?select=price,price_lot_exp&limit=1"; echo
echo "== POST /rpc/volume_24h_by_slab as service_role"
curl -s -X POST "$PR/rpc/volume_24h_by_slab" -H "$SVC" -H 'Content-Type: application/json' -d '{"p_network":"devnet"}'; echo
echo "== typed reads a reader can make: raw price, price/10^ple (NULL -> NULL), price/10^COALESCE(ple,0) (NULL as 0)"
"${PSQL[@]}" -c "SELECT tx_signature, price, price_lot_exp,
  price / power(10::numeric, price_lot_exp) AS per_token_strict,
  price / power(10::numeric, COALESCE(price_lot_exp,0)) AS null_as_0,
  ABS(size)/1e6 * price AS lot_notional_naive
  FROM trades WHERE slab_address='$SLAB' ORDER BY tx_signature"
echo "== launch readers (run.mjs) on seed3.sql at this schema"
"${PSQL[@]}" -q -f "$H/seed3.sql" >/dev/null
(cd "$H" && INDEXER_DATABASE_URL="postgres://postgres@127.0.0.1:$PORT/plx" node run.mjs)
