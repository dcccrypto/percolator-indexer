#!/bin/bash
# Started with `launchctl submit -l idx-slrp-pg -- <this> <dir> <port>` so the postmaster (and every backend
# it forks) runs at DEFAULT priority, not the agent-worker Background throttle (PRI 4).
# Keeps running in the foreground (postgres -D), so launchd's KeepAlive does not respawn it.
export PATH=/opt/homebrew/opt/postgresql@16/bin:/usr/bin:/bin
export LC_ALL=en_US.UTF-8
D=$1; PORT=$2
# shared_buffers 1GB: production-like ratio (hot indexes fit, the 5M heap does not entirely).
exec postgres -D "$D/data" -p "$PORT" -k "$D" -c listen_addresses='127.0.0.1' -c fsync=off \
  -c shared_buffers=1GB -c max_wal_size=8GB -c maintenance_work_mem=1GB -c max_parallel_maintenance_workers=4 \
  -c track_io_timing=on -c log_min_messages=warning -c logging_collector=off >> "$D/pg.log" 2>&1
