#!/bin/bash
# smoke.sh IMAGE: runs the indexer image with a throwaway RPC key file, a stub RPC (answers only getGenesisHash) and a generated manifest; checks for 20 s that the
# container stays up and /health answers (200 or 503), and that the key url does not reach the logs. Needs docker, curl, node on the host.
set -u
IMG=${1:?image}; HERE=$(cd "$(dirname "$0")" && pwd)
PORT=${SMOKE_HEALTH_PORT:-18791}; RPC_PORT=18899; WAIT=${SMOKE_SECS:-20}
T=$(mktemp -d); chmod 755 "$T"; mkdir -p "$T/secrets" "$T/config"; NAME=smoke-indexer-$$; STUB=""
cleanup() { docker rm -f "$NAME" >/dev/null 2>&1; [ -n "$STUB" ] && kill "$STUB" 2>/dev/null; rm -rf "$T"; }
trap cleanup EXIT
fail() { echo "SMOKE FAIL (indexer): $*"; echo "--- container logs"; docker logs "$NAME" 2>&1 | tail -60; exit 1; }
GEN=EtWTRABZaYq6iMfeYKouRu166VU2xqa1wcaWoxPkrZBG; P=11111111111111111111111111111111
echo "{\"schema\":\"percolator-lean-stack/1\",\"network\":\"devnet\",\"genesisHash\":\"$GEN\",\"dex\":\"$P\",\"programs\":{\"percolator\":{\"id\":\"$P\"},\"percolator_vault\":{\"id\":\"$P\"},\"insurance_module\":{\"id\":\"$P\"},\"reward_module\":{\"id\":\"$P\"},\"launcher\":{\"id\":\"$P\"},\"feed_relay\":{\"id\":\"$P\"},\"risk_controller\":{\"id\":\"NOT_DEPLOYED\"}}}" > "$T/config/stack-manifest.public.json"
node "$HERE/fake-rpc.mjs" $RPC_PORT $GEN >/dev/null 2>&1 & STUB=$!; for _ in $(seq 1 30); do curl -s -m 1 -d '{"id":1,"method":"getGenesisHash"}' "http://127.0.0.1:$RPC_PORT/" >/dev/null && break; sleep 0.5; done
echo "http://127.0.0.1:$RPC_PORT/secret-path-$RANDOM$RANDOM" > "$T/secrets/rpc-url"; chmod 644 "$T"/secrets/* "$T"/config/*
docker run -d --name "$NAME" --network host --tmpfs /data:uid=10001,gid=10001,mode=0755 \
  -v "$T/secrets:/run/secrets:ro" -v "$T/config:/config:ro" \
  -e INDEXER_PORT=$PORT -e LEAN_RPC_URL_FILE=/run/secrets/rpc-url -e LEAN_RPC_FALLBACKS=off \
  "$IMG" >/dev/null || fail "docker run"
ANSWERED=""; i=0
while [ $i -lt $WAIT ]; do
  sleep 1; i=$((i+1))
  [ "$(docker inspect -f '{{.State.Running}}' "$NAME")" = true ] || fail "container exited after ${i}s (exit code $(docker inspect -f '{{.State.ExitCode}}' "$NAME"))"
  c=$(curl -s -o "$T/h.json" -w '%{http_code}' -m 3 "http://127.0.0.1:$PORT/health" || true)
  case "$c" in 200|503) ANSWERED="$c"; BODY=$(head -c 400 "$T/h.json") ;; esac
done
[ -n "$ANSWERED" ] || fail "/health never answered"
[ "$(docker inspect -f '{{.State.Running}}' "$NAME")" = true ] || fail "container not running at the end"
docker logs "$NAME" > "$T/logs.txt" 2>&1
grep -qF "$(cat "$T/secrets/rpc-url")" "$T/logs.txt" && fail "the RPC key url appears in the logs"
echo "--- logs (tail)"; tail -15 "$T/logs.txt"
echo "VERIFIED smoke (indexer): container up ${WAIT}s, GET /health -> HTTP $ANSWERED $BODY"
[ -n "${GITHUB_STEP_SUMMARY:-}" ] && echo "- smoke \`indexer\`: up ${WAIT}s, /health HTTP $ANSWERED" >> "$GITHUB_STEP_SUMMARY"
exit 0
