#!/bin/bash
# summ.sh: summarise /tmp/ssn/run (indexer log, forwarder stats, skipped_signatures HTTP) + scratch DB ssn counts.
O=/tmp/ssn/run; L=$O/indexer.log
Q() { /opt/homebrew/opt/postgresql@18/bin/psql -X -At -h 127.0.0.1 -p 57916 -U postgres -d ssn -c "$1"; }
echo "window: $(cat $O/t0) .. $(cat $O/t1 2>/dev/null || echo running)"
echo "--- indexer log counts"
printf "web3 429 retry lines: %s\n" "$(grep -c 'Server responded with 429' $L)"
for p in "SKIPPED unreadable transaction" "SKIPPED v2.2 events" "cursor not advanced" "returned null for a confirmed signature" \
         "still reads as null" "Mass-skip circuit breaker" "skipped_signatures table write failed" "LP-vault cursor advanced past skipped" \
         "Trade backfill complete" "Market discovery complete" "Tier query rejected" "ERROR" "WARN"; do
  printf "%-45s %s\n" "$p" "$(grep -c "$p" $L)"
done
echo "--- skipped_signatures HTTP via proxy (method status count)"
node -e 'const fs=require("fs");const c={};for(const l of fs.readFileSync(process.argv[1],"utf8").split("\n")){try{const j=JSON.parse(l);const k=j.m+" "+j.status;c[k]=(c[k]??0)+1}catch{}}console.log(JSON.stringify(c))' $O/ssig-http.jsonl
echo "--- forwarder"
node -e 'const s=require(process.argv[1]);let tot={};for(const [m,v] of Object.entries(s.byMethod)){const n=Object.values(v).reduce((a,b)=>a+b,0);console.log(m.padEnd(40),JSON.stringify(v),"total",n)};console.log("rpcErr",JSON.stringify(s.rpcErr));console.log("getTransaction sigs requested",s.sigsRequested,"span_s",Math.round((s.now-s.started)/1000))' $O/rpc-stats.json
echo "--- DB"
echo "skipped_signatures by source: $(Q "select coalesce(string_agg(source||'='||n,' '),'none') from (select source,count(*) n from skipped_signatures group by 1) x")"
echo "skipped_signatures pending: $(Q "select count(*) from skipped_signatures where reindexed_at is null")"
echo "trades rows: $(Q "select count(*) from trades")  distinct sigs: $(Q "select count(distinct tx_signature) from trades")"
echo "cursors: $(Q "select count(*) from trade_indexer_cursor")  markets: $(Q "select count(*) from markets")"
echo "lp_vault_events: $(Q "select count(*) from lp_vault_events" 2>&1 | head -1)  v22_events: $(Q "select count(*) from v22_events" 2>&1 | head -1)"
