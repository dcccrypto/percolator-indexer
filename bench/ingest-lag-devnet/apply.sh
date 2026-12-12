#!/bin/bash
# usage: apply.sh  — (re)create the scratch DB: Supabase stub roles, then every supabase/migrations/*.sql of the
# 5e9ecf0 worktree in filename order (ON_ERROR_STOP, --single-transaction; autocommit for the CONCURRENTLY files).
# Harness patch (same as idx-db-fault): markets.keeper_status is never created by repo SQL, so it is added by hand
# right before 20261001020000, which adds the CHECK on it.
set -u
HERE=$(cd "$(dirname "$0")" && pwd); . "$HERE/env.sh"
OUT=$D/apply; mkdir -p "$OUT"
"$PG/psql" -h $D -p $PGPORT_S -U postgres -d postgres -X -q -c "DROP DATABASE IF EXISTS \"$DB\"" -c "CREATE DATABASE \"$DB\"" || exit 1
psqlx() { "$PG/psql" -h $D -p $PGPORT_S -U postgres -d "$DB" -X -q -v ON_ERROR_STOP=1 "$@"; }
psqlx -f "$HERE/stub.sql" >"$OUT/_stub.log" 2>&1 || { echo "stub ERROR"; cat "$OUT/_stub.log"; }
fails=0
for f in $(ls "$WT"/supabase/migrations/*.sql | sort); do
  b=$(basename "$f")
  if [ "${b#20261001020000}" != "$b" ]; then
    psqlx -c "ALTER TABLE public.markets ADD COLUMN IF NOT EXISTS keeper_status text NOT NULL DEFAULT 'active'" >"$OUT/_keeper_stub.log" 2>&1 || { echo "keeper stub ERROR"; fails=$((fails+1)); }
  fi
  TX=--single-transaction; grep -q CONCURRENTLY "$f" && TX=
  if ! psqlx $TX -f "$f" >"$OUT/$b.log" 2>&1; then
    echo "$b ERROR: $(grep -m3 -E 'ERROR|LINE|psql:' "$OUT/$b.log" | tr '\n' ' ')"; fails=$((fails+1))
  fi
done
echo "$DB applied, $fails failure(s)"
