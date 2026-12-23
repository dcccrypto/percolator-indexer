#!/bin/bash
# smoke.sh IMAGE [ROLE]   (ROLE = indexer (default) | obs-selftest | obs-selftest-nodsn)
# An env SENTRY_DSN is always passed too: it must be ignored (events carry the file's key, and without a DSN file obs-selftest still exits 3).
# Runs the image the way the host runs it: read-only root filesystem, /data and /tmp as the only writable paths, all capabilities dropped, secrets as 0400 files owned by
# the service user, a stub RPC (answers only getGenesisHash) and a stub Sentry. indexer: the container must stay up for SMOKE_SECS, /health must answer (200 or 503), the
# SQLite file must be created, no secret may appear in the logs, and no secret except the keyed RPC url may appear in any process environment (see entry.sh); its Sentry
# "started" event must arrive. obs-selftest: exits 0 and its test event arrives. obs-selftest-nodsn: exits 3. Needs docker, curl, node on the host.
set -u
IMG=${1:?image}; ROLE=${2:-indexer}; HERE=$(cd "$(dirname "$0")" && pwd)
PORT=${SMOKE_HEALTH_PORT:-18791}; RPC_PORT=18899; SENTRY_PORT=18900; WAIT=${SMOKE_SECS:-20}
T=$(mktemp -d); chmod 755 "$T"; mkdir -p "$T/secrets" "$T/config"; NAME=smoke-$ROLE-$$; STUB=""; SENTRY=""
SUDO=""; sudo -n true 2>/dev/null && SUDO="sudo -n"
cleanup() { docker rm -f "$NAME" >/dev/null 2>&1; [ -n "$STUB" ] && kill "$STUB" 2>/dev/null; [ -n "$SENTRY" ] && kill "$SENTRY" 2>/dev/null; $SUDO rm -rf "$T"; }
trap cleanup EXIT
fail() { echo "SMOKE FAIL ($ROLE): $*"; echo "--- container logs"; docker logs "$NAME" 2>&1 | tail -60; echo "--- sentry stub"; tail -10 "$T/sentry.log" 2>/dev/null; exit 1; }
GEN=EtWTRABZaYq6iMfeYKouRu166VU2xqa1wcaWoxPkrZBG; P=11111111111111111111111111111111
RO=(--read-only --tmpfs "/tmp:uid=10001,gid=10001,mode=1777" --tmpfs "/data:uid=10001,gid=10001,mode=0755" --cap-drop ALL --security-opt no-new-privileges)
echo "{\"schema\":\"percolator-lean-stack/1\",\"network\":\"devnet\",\"genesisHash\":\"$GEN\",\"dex\":\"$P\",\"programs\":{\"percolator\":{\"id\":\"$P\"},\"percolator_vault\":{\"id\":\"$P\"},\"insurance_module\":{\"id\":\"$P\"},\"reward_module\":{\"id\":\"$P\"},\"launcher\":{\"id\":\"$P\"},\"feed_relay\":{\"id\":\"$P\"},\"risk_controller\":{\"id\":\"NOT_DEPLOYED\"}}}" > "$T/config/stack-manifest.public.json"
node "$HERE/fake-rpc.mjs" $RPC_PORT $GEN >/dev/null 2>&1 & STUB=$!; for _ in $(seq 1 30); do curl -s -m 1 -d '{"id":1,"method":"getGenesisHash"}' "http://127.0.0.1:$RPC_PORT/" >/dev/null && break; sleep 0.5; done
echo "http://127.0.0.1:$RPC_PORT/secret-path-$RANDOM$RANDOM" > "$T/secrets/rpc-url"
echo "http://smokekey@127.0.0.1:$SENTRY_PORT/1" > "$T/secrets/sentry-dsn"
[ "$ROLE" = obs-selftest-nodsn ] && rm -f "$T/secrets/sentry-dsn"
node "$HERE/fake-sentry.mjs" $SENTRY_PORT "$T/sentry.log" >"$T/sentry.err" 2>&1 & SENTRY=$!
for _ in $(seq 1 30); do curl -s -m 1 -o /dev/null -X POST "http://127.0.0.1:$SENTRY_PORT/probe" && break; sleep 0.3; done
kill -0 "$SENTRY" 2>/dev/null || fail "the Sentry stub is not running: $(cat "$T/sentry.err" 2>/dev/null)"
# the values to hunt for are listed BEFORE the files are handed to uid 10001 (the runner could not read them afterwards)
WATCH="$T/watch.txt"; : > "$WATCH"
for f in "$T"/secrets/*; do while IFS= read -r line || [ -n "$line" ]; do [ ${#line} -ge 8 ] && { printf '%s\t%s\n' "$(basename "$f")" "$line" >> "$WATCH"; case "$(basename "$f")" in rpc-url|upstreams) printf '%s\t%s\n' "$(basename "$f")" "${line##*/}" >> "$WATCH" ;; esac; }; done < "$f"; done
printf 'dsn-key\tsmokekey\n' >> "$WATCH"
printf 'env-dsn\tenvkey\n' >> "$WATCH"   # the DSN passed as an env var: it must reach no service process (entry.sh / run.sh unset it)
for f in "$T"/secrets/*; do grep -q "^$(basename "$f")	" "$WATCH" || fail "no watch entry for secret file $(basename "$f") (empty file, or no value of 8+ characters)"; done
[ "$(wc -l < "$WATCH")" -ge 3 ] || fail "the watch list is empty: the secret scan would prove nothing"
# the files as the host gives them: owned by the service user, read-only (0400). Without sudo (a laptop) world-readable instead.
if [ -n "$SUDO" ]; then $SUDO chown -R 10001:10001 "$T/secrets" "$T/config"; $SUDO find "$T/secrets" "$T/config" -type f -exec chmod 0400 {} +; $SUDO chmod 0500 "$T/secrets" "$T/config"; else find "$T/secrets" "$T/config" -type f -exec chmod 644 {} +; fi
RUN_ROLE=$ROLE; [ "$ROLE" = obs-selftest-nodsn ] && RUN_ROLE=obs-selftest
COMMON=(--name "$NAME" --network host "${RO[@]}" -v "$T/secrets:/run/secrets:ro" -v "$T/config:/config:ro"
  -e "SENTRY_DSN=http://envkey@127.0.0.1:$SENTRY_PORT/1" -e "INDEXER_PORT=$PORT" -e LEAN_RPC_URL_FILE=/run/secrets/rpc-url -e LEAN_RPC_FALLBACKS=off)
waitsentry() { for _ in $(seq 1 20); do grep -q "$1" "$T/sentry.log" 2>/dev/null && return 0; sleep 1; done; return 1; }

case "$ROLE" in
obs-selftest|obs-selftest-nodsn)
  docker run "${COMMON[@]}" "$IMG" "$RUN_ROLE" >"$T/self.out" 2>&1; rc=$?
  if [ "$ROLE" = obs-selftest-nodsn ]; then [ $rc = 3 ] || fail "obs-selftest without a DSN file should exit 3 (got $rc)"; echo "VERIFIED smoke ($ROLE): exit 3 without a DSN file"; exit 0; fi
  [ $rc = 0 ] || { cat "$T/self.out"; fail "obs-selftest exit code $rc"; }
  waitsentry "obs-selftest: test event" || fail "the test event never reached the Sentry stub"
  grep -q "key=ok path=/api/1/envelope/" "$T/sentry.log" || fail "the event arrived without the DSN key in the auth header"
  grep -qF smokekey "$T/self.out" && fail "the DSN key is in the selftest output"
  echo "VERIFIED smoke ($ROLE): exit 0, test event received: $(grep 'obs-selftest' "$T/sentry.log" | head -1 | cut -c1-160)"; exit 0 ;;
indexer) ;;
*) fail "unknown role $ROLE" ;;
esac

docker run -d "${COMMON[@]}" "$IMG" >/dev/null || fail "docker run"
ANSWERED=""; i=0
while [ $i -lt $WAIT ]; do
  sleep 1; i=$((i+1))
  [ "$(docker inspect -f '{{.State.Running}}' "$NAME")" = true ] || fail "container exited after ${i}s (exit code $(docker inspect -f '{{.State.ExitCode}}' "$NAME"))"
  c=$(curl -s -o "$T/h.json" -w '%{http_code}' -m 3 "http://127.0.0.1:$PORT/health" || true)
  case "$c" in 200|503) ANSWERED="$c"; BODY=$(head -c 400 "$T/h.json") ;; esac
done
[ -n "$ANSWERED" ] || fail "/health never answered"
[ "$(docker inspect -f '{{.State.Running}}' "$NAME")" = true ] || fail "container not running at the end"
[ "$(docker inspect -f '{{.RestartCount}}' "$NAME")" = 0 ] || fail "container restarted"
# read-only root filesystem really is read-only; /data is writable and holds the SQLite file
[ "$(docker inspect -f '{{.HostConfig.ReadonlyRootfs}}' "$NAME")" = true ] || fail "the container was not started with a read-only root filesystem"
docker exec -u 0 "$NAME" sh -c 'touch /app/probe 2>/dev/null' && fail "the root filesystem is writable, even for root"
docker exec "$NAME" sh -c 'test -s /data/lean.sqlite' || fail "no SQLite file in /data"
# secrets: not in the logs, the container's configured env, the Sentry payloads, and (except the keyed rpc url, which entry.sh puts in the service env) not in any process env
docker logs "$NAME" > "$T/logs.txt" 2>&1
docker inspect -f '{{json .Config.Env}}' "$NAME" > "$T/cfgenv.txt"
docker exec -e SENTRY_DSN= "$NAME" sh -c 'for f in /proc/[0-9]*/environ; do tr "\0" "\n" < "$f" 2>/dev/null; done' > "$T/procenv.txt"
docker exec -e SENTRY_DSN= "$NAME" sh -c 'for p in /proc/[0-9]*; do c=$(tr "\0" " " < "$p/cmdline" 2>/dev/null); case "$c" in *tini*|*entry.sh*|*run.sh*) continue ;; esac; tr "\0" "\n" < "$p/environ" 2>/dev/null; done' > "$T/procenv-children.txt"
[ -s "$T/procenv.txt" ] || fail "could not read the process environments (check cannot run)"
grep -q "^OBS_RELEASE_SHA=" "$T/procenv.txt" || fail "the image's own env (OBS_RELEASE_SHA) is not visible in any process env: the scan cannot see environments"
[ -s "$T/procenv-children.txt" ] || fail "no service process environment could be read"
SEEN_RPC=0
while IFS=$'\t' read -r name val; do
  for w in logs.txt cfgenv.txt sentry.log.raw; do [ "$name$w" = env-dsncfgenv.txt ] && continue; [ -f "$T/$w" ] && grep -qF -- "$val" "$T/$w" && fail "the content of $name is in $w"; done
  if [ "$name" = env-dsn ]; then grep -qF -- "$val" "$T/procenv-children.txt" && fail "the env SENTRY_DSN reached a service process (entry.sh / run.sh must unset it)"; continue; fi
  case "$name" in rpc-url|upstreams) grep -qF -- "$val" "$T/procenv.txt" && SEEN_RPC=1 ;; *) grep -qF -- "$val" "$T/procenv.txt" && fail "the content of $name is in a process environment" ;; esac
done < "$WATCH"
[ "$SEEN_RPC" = 1 ] || fail "the keyed rpc url is not in the service env: the process-env check cannot see environments (or entry.sh changed)"
waitsentry "obs: indexer started" || fail "the indexer's Sentry started event never arrived"
grep -q "key=MISSING" "$T/sentry.log" && fail "an event arrived without the DSN key"
echo "sentry: $(grep 'obs: indexer started' "$T/sentry.log" | head -1 | cut -c1-120)"
echo "--- logs (tail)"; tail -15 "$T/logs.txt"
echo "VERIFIED smoke (indexer): container up ${WAIT}s read-only, restarts 0, GET /health -> HTTP $ANSWERED $BODY"
[ -n "${GITHUB_STEP_SUMMARY:-}" ] && echo "- smoke \`indexer\`: up ${WAIT}s read-only, /health HTTP $ANSWERED" >> "$GITHUB_STEP_SUMMARY"
exit 0
